# MINLZ DICTIONARY SPECIFICATION

This document adds dictionaries to the [MinLZ specification](SPEC.md) and the [SIMD block specification](SPEC_SIMD.md),
in version 1.2 of the format. Anything not described here is as defined there.

A dictionary is data that blocks start from:

* *Content*: up to 128 KiB that blocks copy from as if it had been decoded just before them.
* *Dictionary tables*: Huffman tables that SIMD blocks select instead of coding their own.
* A *phrase book*: up to 65535 *entries* of up to 64 bytes each, which blocks copy whole by number.
* A *repeat position*: the position in the content that the repeat offset of blocks starts at.

The content, the tables and the phrase book may be empty, and all but the content may be absent.
A dictionary may also have a *comment*, text that blocks don't use (1.7).

Blocks that use a dictionary have block types of their own (2).
A stream embeds its dictionary, or names it by its ID, right after the stream identifier (3.1, 3.2).

# DICTIONARY FORMAT

## 1 Layout

    dictionary:   | ID | flags | comment | repeat | tables | phrase book | content |

    comment:      | uvarint size | block |                           if flags bit 3 is set
    repeat:       | uvarint position |                               if flags bit 0 is set
    tables:       | uvarint size | counts | table | table | ... |    if flags bit 1 is set
    phrase book:  | uvarint size | block |                           if flags bit 2 is set
    content:      | block |                                          always

| Flags bits | Meaning                         |
|------------|---------------------------------|
| 0          | A repeat position follows (1.2) |
| 1          | Dictionary tables follow (1.3)  |
| 2          | A phrase book follows (1.4)     |
| 3          | A comment follows (1.7)         |
| 4-7        | Reserved, must be 0             |

The ID is 8 bytes, and the flags 1 byte.
The size before the comment, the tables and the phrase book is the number of bytes of the section after the uvarint.
Uvarints are as in [SPEC_SIMD.md](SPEC_SIMD.md) 2.1: at most 10 bytes, and not necessarily minimal.
The data of a section must end exactly at its size.

The content is the rest of the dictionary, and is always present (1.5).
So the smallest dictionary is 10 bytes: the ID, a flags byte of 0, and an empty content block.

The comment, the tables, the phrase book and the content are the sections of the dictionary.
A dictionary is valid only if its repeat position and all its sections are (A.1).
A block of type 2-5 uses the content, a block of type 4 or 5 the phrase book, and a block that selects a dictionary table (2.3) the tables.
No block uses the comment.

A decoder checks every section when it reads a dictionary, also sections that no block uses,
so that all decoders accept and reject the same dictionaries (A.1).
The sizes still let a reader that only needs some sections, such as the ID or the comment, skip the others.

### 1.1 ID

The ID is the XXH3 64-bit hash (seed 0) of the dictionary as stored after the ID, but without its comment,
in 8 bytes little endian. The hashed bytes are the flags byte with bit 3 cleared, followed by everything after the comment.
Without a comment, they are everything after the ID.
A reader checks the ID before it decodes any section of the dictionary.

The ID names the dictionary in streams (3.2). Dictionaries with the same ID are taken to be the same dictionary, whatever their comments.
As it hashes the stored bytes, the same dictionary stored differently has another ID,
but adding, changing or removing its comment doesn't change the ID.

### 1.2 Repeat Position

    repeat:  | uvarint position |

The repeat position is a position in the content, counted from its first byte as 0. Blocks start with a repeat offset that points to it (2.1).
It must be less than the size of the content, so a dictionary with an empty content has no repeat position.

### 1.3 Dictionary Tables

    tables:  | uvarint size | counts | table | table | ... |

The counts are 5 bytes: the number of dictionary tables of the tokens, literal lengths, offset symbols, escapes and literals,
in this order. Each count is 0-4, and 0-3 for the literals.

The tables follow in the same order, stream by stream. The n-th table of a stream, counting from 0, is its dictionary table n (2.3).
A table is a mode byte, followed by the table as a chunk or literal record stores it ([SPEC_SIMD.md](SPEC_SIMD.md) 2.3, 3, 4.1):

| Mode | Table                                                                | Streams       |
|------|----------------------------------------------------------------------|---------------|
| 2    | Code lengths                                                         | All           |
| 3    | Class lengths                                                        | All           |
| 4    | Class lengths of the delta layout ([SPEC_SIMD.md](SPEC_SIMD.md) A.6) | Literals only |

Token tables have the range of type 4 blocks (2.4): 100 bytes of code lengths, or 15 bytes of class lengths.
The tables of the other streams have the sizes of [SPEC_SIMD.md](SPEC_SIMD.md) 3 and 4.2.

Non SIMD MinLZ blocks ignore the dictionary tables.

### 1.4 Phrase Book

    phrase book:  | uvarint size | block |

The block decodes to:

    | count | lengths | bytes |

| Part    | Size               | Meaning                                      |
|---------|--------------------|----------------------------------------------|
| count   | 2 bytes            | Number of entries, little endian (0-65535)   |
| lengths | 1 byte per entry   | Each entry's length, in entry order (0-64)   |
| bytes   | Sum of the lengths | The entries' bytes, in entry order           |

The block decodes to exactly `2 + count + the sum of the lengths` bytes, at most 4,259,777.

Entries are numbered from 0. Entry `i` is the `lengths[i]` bytes that start after the sum of the lengths before it.
An entry of length 0 copies nothing, and so does an entry number of `count` or above.

Blocks of type 4 and 5 copy entries (2.4, 2.5). A dictionary with flags bit 2 set has a phrase book, also with a count of 0.

### 1.5 Content

The content is a block that decodes to at most 128 KiB (131072 bytes), or to nothing.
An empty content is a block that decodes to nothing, such as the single byte 0, an empty MinLZ block ([SPEC.md](SPEC.md) 1.0).

### 1.6 Stored Blocks

The comment, the phrase book and the content are each stored as a MinLZ block (type 0, [SPEC.md](SPEC.md)) or a SIMD block (type 1, [SPEC_SIMD.md](SPEC_SIMD.md)),
starting with its indicator byte, which must be 0. They must not use a dictionary.
The SIMD flag of the stream identifier ([SPEC.md](SPEC.md) 4.1) does not apply to them.

A MinLZ block with decoded size 0 holds its bytes as they are, at least one ([SPEC.md](SPEC.md) 1.1). An empty section is the block `00`.

### 1.7 Comment

    comment:  | uvarint size | block |

The block decodes to the comment: text of at most 16384 bytes, which must be valid UTF-8 ([RFC 3629](https://www.rfc-editor.org/rfc/rfc3629)).
A dictionary with flags bit 3 set has a comment, also an empty one.

The ID does not hash the comment (1.1).

# BLOCKS WITH A DICTIONARY

## 2 Block Types

The block type in the header varint ([SPEC.md](SPEC.md) 1.1, [SPEC_SIMD.md](SPEC_SIMD.md) 1.0) says whether a block uses a dictionary:

| Type  | Block                                                   |
|-------|---------------------------------------------------------|
| 0     | MinLZ block ([SPEC.md](SPEC.md))                        |
| 1     | SIMD block ([SPEC_SIMD.md](SPEC_SIMD.md))               |
| 2     | SIMD block that uses a dictionary                       |
| 3     | MinLZ block that uses a dictionary                      |
| 4     | SIMD block that uses a dictionary and its phrase book   |
| 5     | MinLZ block that uses a dictionary and its phrase book  |
| 6-255 | Reserved                                                |

A decoder must reject a block of type 2-5 if it has no dictionary,
and a block of type 4 or 5 if the dictionary has no phrase book.

Blocks do not identify their dictionary: the caller passes the one they were encoded with.
A block decoded with a different dictionary is not detected. An application can store the dictionary's ID (1.1) with its blocks to check it.

### 2.1 Decoding

A block of type 2 or 4 decodes as a SIMD block, and a block of type 3 or 5 as a MinLZ block, with these changes:

* Before the block, the output holds the content of the dictionary. Its first byte is position 0,
  and the first byte of the block follows its last byte. All rules that use positions count from there:
  * Copies may reach into the content. A MinLZ copy or repeat must not reach before position 0 ([SPEC.md](SPEC.md) 2.2).
    A SIMD offset larger than the position is clamped to it ([SPEC_SIMD.md](SPEC_SIMD.md) 4.3).
  * Delta references ([SPEC_SIMD.md](SPEC_SIMD.md) 4.5) and the no-overlap rules ([SPEC_SIMD.md](SPEC_SIMD.md) 4.1, 4.3) use these positions.
    So the delta references of the first operation are bytes of the content; with an empty content, they are 0.
* The repeat offset starts at 1, or, if the dictionary has a repeat position (1.2), at the size of the content minus the position.
  A repeat at the start of the block then copies from the repeat position, unless the no-overlap rule ([SPEC_SIMD.md](SPEC_SIMD.md) 4.3) raises its offset.
* SIMD blocks start without current tables, and their records may select dictionary tables (2.3).
* The first operation of a SIMD block may have no literals.
  A match of 1 byte or more must not start at position 0, which an empty content and a first operation without literals allow:
  there every offset clamps to 0. Entry operations (2.4) are not matches, and may start at position 0.
* A SIMD block may have no literal blocks, if its operations output all of it. Its literal section is then only its `R`, 0.

The output of the block is what follows the content.

### 2.2 Size Limits

The decoded size in the header is the size of the block alone. It is at least 1:
the form of [SPEC.md](SPEC.md) 1.1 with decoded size 0, which holds the bytes as they are, is only for type 0 blocks.
The content plus the decoded size must not exceed 8 MiB.

The other limits count only the block: the chunk and literal block limits ([SPEC_SIMD.md](SPEC_SIMD.md) 1.1),
the rule that a SIMD block is at least 64 bytes smaller than its decoded size ([SPEC_SIMD.md](SPEC_SIMD.md) 1.1),
and the rule that a MinLZ block is not bigger than its decoded size ([SPEC.md](SPEC.md) 1.1).

### 2.3 Dictionary Tables

In blocks of type 2 and 4, the modes of record entries ([SPEC_SIMD.md](SPEC_SIMD.md) 2.2) that are invalid in type 1 blocks select a dictionary table:

| Mode | Chunk records ([SPEC_SIMD.md](SPEC_SIMD.md) 4.1) | Literal records ([SPEC_SIMD.md](SPEC_SIMD.md) 3) |
|------|--------------------------------------------------|--------------------------------------------------|
| 4    | Dictionary table 0 of the stream                 | Delta class lengths, as in type 1 blocks         |
| 5-7  | Dictionary tables 1-3 of the stream              | Dictionary tables 0-2 of the literals            |

* No table follows the varint, and the stored data is as for mode 1.
* The dictionary must have the table selected.
* The record entry of the offset bits keeps mode 0.
* A dictionary table does not become the current table. Mode 1 uses the last table that the block set itself,
  with modes 2-4 in literal records and 2-3 in chunk records.
* A block of type 2 may select a token table with codes for tokens 136-199, but must not have such tokens.

### 2.4 Entries in SIMD Blocks

A block of type 4 can copy entries of the phrase book (1.4). Its tokens add match length codes 34-49, the *entry codes*,
so tokens range 0-199. An *entry operation*, an operation whose token has an entry code, copies a whole entry instead of a match.

The bits of a token with an entry code:

| Token bits | Meaning                          |
|------------|----------------------------------|
| 0          | Reserved, must be 0              |
| 1          | Literals, as in other tokens     |
| 2-7        | Entry code 34 + n, with n = 0-15 |

Entry code 34 + n reads n raw bits, and the entry number is `2^n - 1` plus their value.
So entry code 34 is entry 0, 35 is entry 1 or 2, 36 is entry 3-6, and so on up to 49, which is entry 32767-65534.

An entry operation:

1. With literals: copies as many literals as the next literal length.
2. Reads the n raw bits of its entry number from the offset bits, in operation order,
   as an offset reads its raw bits ([SPEC_SIMD.md](SPEC_SIMD.md) 4.4). It reads no offset symbol and no match length escape.
3. Copies the bytes of the entry. An entry of length 0, or an entry number of the count or above, copies nothing (1.4).

An entry operation does not change the repeat offset.
In a chunk with the delta flag, its literals are stored as differences like those of other operations,
with the repeat offset before the operation ([SPEC_SIMD.md](SPEC_SIMD.md) 4.5).

The streams of a chunk ([SPEC_SIMD.md](SPEC_SIMD.md) 4.1) hold:

| Stream          | Number of values                                                                       |
|-----------------|----------------------------------------------------------------------------------------|
| Tokens          | One per operation                                                                      |
| Literal lengths | One per token with the literals bit                                                    |
| Offset symbols  | One per token without the repeat bit, other than tokens with an entry code             |
| Escapes         | One per literal length 33, and one per token with match length code 33                 |
| Offset bits     | The raw bits of the offset symbols and of the entry numbers, rounded up to whole bytes |

An entry operation without literals can output nothing, but a chunk must still output at least as many bytes
as it has operations ([SPEC_SIMD.md](SPEC_SIMD.md) 4.2). The tokens don't give the lengths of the entries,
so a decoder can only check this after it runs the chunk.

Token tables of type 4 blocks cover tokens 0-199: code lengths take 100 bytes, and class lengths 15 bytes.
The 30 class lengths extend the 22 of [SPEC_SIMD.md](SPEC_SIMD.md) A.4 with four groups of entry codes and a flag code for entry codes:

| Lengths | Codes for                                                                                                            |
|---------|----------------------------------------------------------------------------------------------------------------------|
| 0-13    | Match length code groups `0`, `1-3`, `4`, `5`, `6`, `7`, `8`, `9-10`, `11-12`, `13-16`, `17-24`, `25-31`, `32`, `33` |
| 14-17   | Entry code groups `34-37`, `38-41`, `42-45`, `46-49`                                                                 |
| 18-21   | Flags 0-3, for match length codes 0-31                                                                               |
| 22-25   | Flags 0-3, for match length codes 32-33                                                                              |
| 26-29   | Flags 0-3, for entry codes                                                                                           |

They work as in A.4. A token's code length is the length of its group, plus its in-group length,
plus the length of its flags (token bits 0-1) in the flag code for its match length code.
A token has no code if its group length or its flag length is 0.
The 18 group lengths must be a complete code, as must each of the three flag codes. No code may be longer than 11 bits.

Entry codes have no flags 1 and 3, as bit 0 must be 0. So in class lengths, lengths 27 and 29 are 0,
and in code lengths, the lengths of tokens with an entry code and bit 0 set are 0.

The group (class) and in-group length of each match length code; codes 0-33 are as in A.4:

```
Class, match length codes 0-49:
 0,  1,  1,  1,  2,  3,  4,  5,  6,  7,  7,  8,  8,  9,  9,  9,
 9, 10, 10, 10, 10, 10, 10, 10, 10, 11, 11, 11, 11, 11, 11, 11,
12, 13, 14, 14, 14, 14, 15, 15, 15, 15, 16, 16, 16, 16, 17, 17,
17, 17

In-class length, match length codes 0-49:
 0,  1,  2,  2,  0,  0,  0,  0,  0,  1,  1,  1,  1,  2,  2,  2,
 2,  3,  3,  3,  3,  3,  3,  3,  3,  2,  3,  3,  3,  3,  3,  3,
 0,  0,  2,  2,  2,  2,  2,  2,  2,  2,  2,  2,  2,  2,  2,  2,
 2,  2
```

Blocks of type 2 keep the token range 0-135 and the table sizes of [SPEC_SIMD.md](SPEC_SIMD.md) 4.2.

### 2.5 Entries in MinLZ Blocks

A block of type 5 decodes as a block of type 3, except for repeat length values 25-28: tag 00 with bit 2 set ([SPEC.md](SPEC.md) 2.1).
Literals are unchanged. The length value of a repeat means:

| Value | Type 5                                                                                                     |
|-------|------------------------------------------------------------------------------------------------------------|
| 0-24  | Repeat of 1 + value bytes, as in type 3                                                                    |
| 25    | Entry with literals: read 1 byte. Bits 0-5 are the entry number (0-63), bits 6-7 literals - 1 (1-4)        |
| 26    | Entry: read 1 byte, the entry number (0-255)                                                               |
| 27    | Entry with literals: read 2 bytes. Bits 0-13 are the entry number (0-16383), bits 14-15 literals - 1 (1-4) |
| 28    | Entry: read 2 bytes, the entry number (0-65535)                                                            |
| 29-31 | Repeat of 30 + read 1-3 bytes, as in type 3                                                                |

* Values 27 and 28 read their 2 bytes little endian.
* The literals of values 25 and 27 follow the bytes read, and are output before the entry, as fused literals ([SPEC.md](SPEC.md) 2.2.1).
* An entry operation copies the bytes of the entry (1.4), and does not change the repeat offset.
* A repeat of 26-29 bytes has no length value of its own. It is written as two repeats, which continue the same copy.

# STREAM FORMAT

## 3.1 Stream Identifier

The dictionary flag is bit 0 of the first extension byte of the stream identifier ([SPEC.md](SPEC.md) 4.1.2).
It is set if and only if a dictionary chunk (3.2) directly follows the identifier.
A sidecar has the stream identifiers of its main stream ([SPEC_SEARCH.md](SPEC_SEARCH.md) 1.1), and references the dictionary chunk instead (3.5).

## 3.2 Dictionary Chunks (chunk types 0x21 and 0x22)

| Chunk                     | Data                                      |
|---------------------------|-------------------------------------------|
| 0x21, dictionary          | The dictionary (1)                        |
| 0x22, dictionary ID       | The ID of the dictionary (1.1), 8 bytes   |

Both are non-skippable. A dictionary chunk directly follows a stream identifier with the dictionary flag, and appears nowhere else.
Other chunks that [SPEC_SEARCH.md](SPEC_SEARCH.md) 2.0 places after the identifier, such as 0x44, follow the dictionary chunk.

The dictionary applies to the blocks of the stream, up to its EOF chunk.
A stream identifier after the EOF chunk starts a new stream, with its own dictionary or none.
Dictionary chunks output nothing, and the size in the EOF chunk ([SPEC.md](SPEC.md) 4.6) does not count the content.

A decoder keeps a list of up to 8 dictionaries embedded in 0x21 chunks, by ID, most recently used first.
The list starts empty where the decoder starts reading, and carries over from one stream to the next:

* A 0x21 chunk puts its dictionary's ID first, and removes it from a later place in the list.
* A 0x22 chunk whose ID is in the list moves it to the first place.
* When the list holds 9 IDs, the last one is removed.

A 0x22 chunk resolves to the dictionary in the list with its ID, or, if the list has none, to the dictionary with that ID
that the application gives the decoder.
A writer must not name a dictionary in a 0x22 chunk that a 0x21 chunk embedded earlier in the file, but that is no longer in the list.

If neither the list nor the application has the ID, the dictionary is missing: the decoder stops at the 0x22 chunk,
and reports the dictionary as missing, not the stream as corrupt.

A decoder that starts at an index entry resolves 0x22 chunks as 3.4 says.

## 3.3 Blocks

Blocks of type 2 and 4 are stored in chunk 0x10 ([SPEC.md](SPEC.md) 4.5B).
Blocks of type 3 and 5 are stored in chunks 0x02 and 0x03 ([SPEC.md](SPEC.md) 4.4, 4.5).
Only streams with a dictionary may hold blocks of type 2-5. They may also hold blocks of type 0 and 1.
As with type 1 blocks, a stream with blocks of type 2 or 4 must have the SIMD flag set ([SPEC.md](SPEC.md) 4.5B).

The checksum of chunk 0x02 and the hash of chunk 0x10 are of the block's output, without the content.
Chunk 0x03 keeps its checksum of the compressed block ([SPEC.md](SPEC.md) 4.5).

The content plus the decoded size of a block of type 2-5 must not exceed the maximum block size of the stream identifier ([SPEC.md](SPEC.md) 4.1.1),
and decoders must reject a block that does. So no block can use a content as large as the maximum block size.
The maximum block size does not limit the phrase book, nor the dictionary chunk.

## 3.4 Index (chunk type 0x41)

An index ([SPEC.md](SPEC.md) 4.12) with a stored entry in a stream with a dictionary is stored in chunk 0x41, which is skippable.
A 0x40 index must not have such an entry. Other indexes may also be stored in 0x41, but writers should store them in 0x40,
which older readers understand. The implicit entry 0,0 is not a stored entry.
It adds the streams of the entries, with their identifiers and dictionaries, so that a decoder can start at an entry
as at the start of its stream.

| Content                                   | Format                                                                                  |
|-------------------------------------------|-----------------------------------------------------------------------------------------|
| ID, `[1]byte`                             | Always 0x41                                                                             |
| Data Length, `[3]byte`                    | As in 0x40                                                                              |
| Header `[6]byte`                          | "mZIDx\x00"                                                                             |
| UncompressedSize ... CompressedOffsets    | As in 0x40                                                                              |
| Streams, Varint                           | The number of streams listed, 0-131072                                                  |
| Per stream: Position Varint, Identifier, and with the dictionary flag ID `[8]byte` and Size Varint | The compressed offset of the stream identifier; the stream info byte and the extension bytes of the identifier ([SPEC.md](SPEC.md) 4.1); the ID (1.1) of the stream's dictionary; and the size of its dictionary chunk, the 4-byte chunk header included, if that is a 0x21 chunk, or 0 if it is a 0x22 chunk |
| Block Size, `[4]byte`                     | As in 0x40                                                                              |
| Trailer `[6]byte`                         | "\x00xDIZm"                                                                             |

The fields of each stream follow each other, and the streams follow each other: Position, Identifier, ID, Size, then the next stream.
Varints are signed zigzag varints, as in 0x40 ([SPEC.md](SPEC.md) 4.12): a count of 1 stream is stored as `02`.
None of the new values is negative. Positions count from compressed offset 0, as the compressed offsets of entries do,
and are stored as they are, not as differences.
The identifier of a listed stream is its info byte and as many extension bytes as it announces ([SPEC.md](SPEC.md) 4.1.2).
A stream identifier chunk is 10 bytes plus one byte per extension byte, its 4-byte chunk header included,
and the dictionary chunk directly follows it (3.2).

The streams are listed in the order of their positions, which strictly increase.
The list must hold every stream that holds a stored entry, and may hold others.
The stream of an entry is the listed stream with the largest position at or below the entry's compressed offset.

For each dictionary that a 0x22 chunk names, a writer should also list the first stream that embeds that dictionary
in a 0x21 chunk before the 0x22 chunk, if there is one, so that a decoder can read the dictionary from the file.
A writer may leave such streams out, for instance to stay within the limit of streams.
They never change the output, only whether a decoder needs the dictionary from the application.

An entry must lie in its stream: at its stream identifier, or after its dictionary chunk, or after its identifier if it has
no dictionary; and before its EOF chunk. So an entry never points into an identifier, to or into a dictionary chunk,
to an EOF chunk, or between an EOF chunk and the next stream identifier.
A stored entry at 0,0 is no exception: its stream is listed.
The implicit entry 0,0 needs no listed stream: a decoder that starts there reads the stream from its start.

To decode from an entry, a decoder first reads the start of the entry's stream at its position: the stream identifier,
and with the dictionary flag the dictionary chunk after it, which is Size bytes for a 0x21 chunk and 12 bytes for a 0x22 chunk.
It checks that they are what the index lists, the identifier byte for byte (A.3),
and then decodes from the entry as if it had read the stream from its start.
Two things differ from a decoder that starts at the beginning of the file:
the list of 3.2 starts empty at the stream identifier, and the size in the EOF chunk can't be checked exactly ([SPEC.md](SPEC.md) 4.6).
When it reads a stream identifier, that identifier and the dictionary chunk after it apply from there on.

The decoder resolves a 0x22 chunk, of the entry's stream or of a later one, to a dictionary with its ID from any of these, in any order:

* the list of 3.2;
* the 0x21 chunk of a listed stream with that ID, which does not enter the list;
* a dictionary with that ID that the decoder read and checked before, for instance when it started at another entry;
* the application.

Dictionaries with the same ID are the same (1.1), so the order only changes which chunks the decoder reads.
If none of them has the dictionary, it is missing (3.2). A decoder that misses the dictionary of the entry's stream
reports it before it decodes from the entry.
Such a decoder can't check the writer rule of 3.2 for dictionaries embedded before the entry's stream.
A decoder that reads the file from its start may ignore the index.

A decoder that starts at an entry of a 0x40 index has no dictionary until it reads a stream identifier, so it rejects blocks of type 2-5 before that.

## 3.5 Sidecar Search Streams

A sidecar ([SPEC_SEARCH.md](SPEC_SEARCH.md) 1.1) of a stream with a dictionary references the main stream's dictionary chunk (0x21 or 0x22)
as it references blocks, with a Remote Block Reference (chunk 0x47, [SPEC_SEARCH.md](SPEC_SEARCH.md) 2.3):

* The first 0x47 chunk after a stream identifier with the dictionary flag starts with the reference to the dictionary chunk.
  Only a 0x44 chunk may come between the identifier and that 0x47 chunk.
  The 0x47 chunk may go on with references to the blocks after the dictionary chunk.
* A dictionary chunk outputs nothing, so the size field of its reference (the maximum block size minus the block size)
  is the maximum block size.
* A searcher resolves a 0x22 chunk as a decoder does (3.2), with the 0x21 chunks that the sidecar references as the embedded dictionaries.

Search tables (chunks 0x44-0x46) cover the output of a block, which doesn't include the content.

# APPENDIX A: VALIDATION

A decoder must report an error for each case listed below, in addition to those of [SPEC.md](SPEC.md) and [SPEC_SIMD.md](SPEC_SIMD.md) Appendix B.
None of the checks is optional: decoders reject the same input.

## A.1 Dictionary

A decoder checks all of these when it reads a dictionary, before it decodes a block with it,
whether or not a block uses the section (1).

* A dictionary that ends before its content block.
* An ID that is not the hash of the dictionary without its comment (1.1).
* Reserved flag bits that are set.
* A repeat position longer than 10 bytes, or not less than the size of the content (1.2).
* A section size longer than 10 bytes, above 64 bits, or past the end of the dictionary, or a section whose data does not end exactly at its size.
* A count above 4, or above 3 for the literals.
* A table mode other than 2 or 3, or 2-4 for the literals.
* A table that breaks the table rules of [SPEC_SIMD.md](SPEC_SIMD.md) B.3, with the token layout of 2.4.
* A comment, phrase book or content that is not a valid block of type 0 or 1 (1.6).
* A phrase book that doesn't decode to exactly its count, lengths and bytes, or with a length above 64.
* A content that decodes to more than 128 KiB.
* A comment that decodes to more than 16384 bytes, or to bytes that are not valid UTF-8 (1.7).

## A.2 Blocks

Positions count from the start of the content (2.1).

All blocks of type 2-5:

* A block without a dictionary, or a block of type 4 or 5 whose dictionary has no phrase book (2).
* A decoded size of 0, or the content plus the decoded size above 8 MiB (2.2).

MinLZ blocks, types 3 and 5:

* A copy or repeat whose offset is larger than its position.

SIMD blocks, types 2 and 4:

* A mode that selects a dictionary table the dictionary doesn't have, or offset bits in a mode other than 0 (2.3).
* A match of 1 byte or more that starts at position 0 (2.1).
* In type 2: a token above 135, also when the token table is a dictionary table with codes up to 199 (2.3).
* In type 4: a token above 199, or an entry token (match length code 34-49) with bit 0 set (2.4).
* In type 4: a token table of the block that gives an entry token with bit 0 set a code.
  In code lengths that is a length above 0 for such a token, and in class lengths a length 27 or 29 above 0 (2.4).

Offsets larger than the position are clamped in SIMD blocks, not errors, as in [SPEC_SIMD.md](SPEC_SIMD.md) 4.3.
An entry number of the count or above is not an error in types 4 and 5: the entry copies nothing (1.4).

These checks of [SPEC_SIMD.md](SPEC_SIMD.md) Appendix B change in types 2 and 4:

| Check                                                         | In types 2 and 4                                                                   |
|---------------------------------------------------------------|------------------------------------------------------------------------------------|
| A literal section without literal blocks (B.2)                | Allowed (2.1)                                                                      |
| Modes 5-7, and mode 4 outside the literals (B.3)              | Allowed when they select a table the dictionary has (2.3)                          |
| Tokens above 135, and codes for them (B.3)                    | Allowed in type 4, whose tokens range 0-199 (2.4). Codes for them are also allowed in a dictionary token table that a type 2 block selects (2.3) |
| Token class lengths that are not complete codes (B.3)         | In type 4, the 18 group lengths and the three flag codes of 2.4                    |
| A block whose first operation has no literals (B.5)           | Allowed (2.1)                                                                      |
| A chunk that outputs fewer bytes than it has operations (B.4) | Still an error. In type 4 it can only be checked after the chunk runs (2.4)        |

## A.3 Streams

* In a stream that is not a sidecar: an identifier with the dictionary flag that is not directly followed by a dictionary chunk,
  or a dictionary chunk anywhere else, including at an index entry.
* A 0x21 chunk that does not hold a valid dictionary, checked as A.1 says, or a 0x22 chunk whose length is not 8.
* A block of type 2-5 in a stream without a dictionary, a block of type 2 or 4 in a chunk other than 0x10,
  or a block of type 3 or 5 in a chunk other than 0x02 or 0x03.
* The content plus the decoded size of a block of type 2-5 above the maximum block size of the stream identifier.
* In a 0x41 index:
  * a wrong header or trailer, more than 131072 streams, or a negative value in the fields that 0x41 adds;
  * positions that don't strictly increase, or a position at or above CompressedSize when that is known;
  * a listed stream whose identifier and dictionary chunk extend past the position of the next listed stream;
  * an identifier that a stream identifier can't have ([SPEC.md](SPEC.md) 4.1);
  * a Size of 1-13 or above 16777219, which no 0x21 chunk can have (1);
  * a stored entry with no listed stream at or below it, or an entry inside the identifier or the dictionary chunk
    of its stream, other than at the first byte of the identifier.
* When a decoder reads the identifier or the dictionary chunk of a listed stream (3.4): no stream identifier at its position,
  an identifier other than the listed one, or a dictionary chunk of another type or size, or with another ID.
* When a decoder that started at an entry reads a stream identifier that the index doesn't list:
  a stored entry at or after that identifier and before the next listed position.
* In a sidecar with the dictionary flag: a first 0x47 chunk that doesn't start with the reference to the dictionary chunk,
  or a chunk other than 0x44 before it.

A 0x22 chunk that resolves to no dictionary is reported as a missing dictionary (3.2), not as an error in the stream.

# APPENDIX B: IMPLEMENTATION NOTES

These notes are not part of the format.

* A dictionary of content alone can be stored as its ID, a flags byte of 0, and the content as a MinLZ block with decoded size 0:
  `00 00` followed by the content, or the single byte 0 for an empty content.
  Implementations that store it this way give the same content the same ID (1.1).
* A decoder can keep the content at the start of its output buffer, and decode each block after it.
  The content is never written by blocks, so it is copied there once.
* The bytes of the phrase book can be used in place. One pass over the lengths gives each entry's position.
  With 64 readable bytes after the entries, an entry copies as two 32-byte copies.
  Its output then needs 64 bytes of slack, or an exact copy near the end of the block.
* An entry operation outputs its literals plus 0-64 bytes, so the tokens of a chunk bound its output from above,
  at 64 bytes per entry operation. When the bound fits in the rest of the decoded size, the chunk passes the check of
  [SPEC_SIMD.md](SPEC_SIMD.md) B.6 against the decoded size without the entry lengths. Otherwise the bound proves nothing:
  the decoder adds up the lengths of the chunk's entries, or checks each operation.
  Whether the chunk output at least one byte per operation is known after it runs.
* The trick of [SPEC_SIMD.md](SPEC_SIMD.md) B.6 for the delta references of the first operation, a 0 at position 0,
  only works with an empty content (2.1). Entry operations that output nothing can come before the first output byte,
  so a decoder that stores past an operation's output, such as 64 bytes of an entry, must keep that 0:
  run the operations at position 0 exactly, or write the 0 again.
* A type 4 block without entry operations, whose own token tables have no codes for entry tokens, can be written as type 2
  with the same chunk data. Only the block type and the form of its own token tables change ([SPEC_SIMD.md](SPEC_SIMD.md) 4.2).
  It can still select the same dictionary token tables, also ones with codes for entry tokens (2.3).
* Blocks of type 5 differ from type 3 only in repeat length values 25-28, so the block type selects the decode loop before decoding.
  A type 5 block without entry operations is a type 3 block with the same output, so it can be written as type 3
  by changing only the block type. A type 3 block that does not use values 25-28 is likewise a type 5 block.
* When splitting a repeat of 26-29 bytes, a first part of 22 bytes avoids repeats of 1 and 2 bytes ([SPEC.md](SPEC.md), Implementation Notes).
* The safe fused literals of [SPEC.md](SPEC.md) (Implementation Notes) rely on a match of at least 4 bytes after the literals.
  An entry can be shorter or empty, so the literals of type 5 values 25 and 27 need an exact copy near the end of the block, or slack after the output.
