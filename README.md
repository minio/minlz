# MinLZ

MinLZ is a LZ77-type compressor with a fixed byte-aligned encoding, 
in the similar class to Snappy and LZ4.

The goal of MinLZ is to provide a fast, low memory compression algorithm 
that can be used for fast compression of data, where encoding
and/or decoding speed is the primary concern. 

MinLZ is designed to operate *faster than IO* for both 
compression and decompression.

It is a viable "always on" option, even if some content already is compressed.

If slow compression is acceptable, MinLZ can be configured to produce a high
compression ratio while retaining a high decompression speed.

* Best in class compression
* Block or Streaming interfaces
* Very fast decompression, even as pure Go
* AMD64 encoder+decoder assembly
* ARM64 encoder+decoder assembly
* Adjustable Compression (4 levels)
* SIMD blocks: Huffman coded blocks that decode with AVX2, AVX-512 or NEON
* Dictionaries, which make small blocks of similar data compress much better
* Concurrent stream Compression
* Concurrent stream Decompression
* Skip forward in compressed streams via independent blocks
* Random seeking with optional index
* Stream EOF validation
* Automatic stream size padding
* Custom encoders for small blocks
* Skippable/Non-skippable user blocks
* Detailed control of memory under decompression
* Fast detection of pre-compressed data
* Powerful commandline utility
* Customizable Bloom Filter Stream Search 

This package implements the MinLZ specification v1.2 in Go.

For format specification see the included [SPEC.md](SPEC.md), [SPEC_SIMD.md](SPEC_SIMD.md) and [SPEC_DICT.md](SPEC_DICT.md).

# Dictionaries

A small block compresses poorly on its own: there is little before it to copy from.
A dictionary gives every block shared data to start from, built from samples of data like the blocks:
content that blocks copy from as if it came just before them, a phrase book of strings that blocks copy by number,
and for SIMD blocks, tables that they use instead of coding their own.
Records, log lines, messages and other small blocks of similar data compress much better with one.
Streams of uniform data can include the dictionary they were built with, and often still come out smaller.

```
λ mz dict build -level 3 -o records.mzd samples/*.json
λ mz c -dict records.mzd data.json
```

* [DICTIONARIES.md](DICTIONARIES.md) is a guide: when dictionaries help, how to build good ones, and how to use them.
* [Dictionaries](#dictionaries-1) under Usage shows the Go API, and [Dictionaries](#dictionaries-2) under the commandline utility the `mz dict` commands.
* [SPEC_DICT.md](SPEC_DICT.md) specifies dictionaries, and the blocks and streams that use them.

# Changelog

* [v1.3.0](https://github.com/minio/minlz/releases/tag/v1.3.0)
  * Add SIMD blocks, format specification v1.1. See "SIMD Blocks" below.
    * Levels 4 to 7, with optional delta literals.
    * AVX2, AVX-512 and NEON decoding; amd64 and arm64 assembly encoders.
    * Streams with SIMD blocks, checked with XXH3.
    * `mz c` writes SIMD blocks by default. Use `-classic` for blocks that all MinLZ decoders can read.
    * `mz stats` and `mz d -block-debug` show the operations and streams of SIMD blocks.

* [v1.2.0](https://github.com/minio/minlz/releases/tag/v1.2.0)
  * Add [MinLZ Search](https://github.com/minio/minlz/blob/main/SEARCH.md).
  * Add mz stats in https://github.com/minio/minlz/pull/39
  * Align assembly encoders with Go in https://github.com/minio/minlz/pull/47
  * l3: Do re-matching on borders in https://github.com/minio/minlz/pull/53
 
* [v1.1.0](https://github.com/minio/minlz/releases/tag/v1.1.0)
  * Added SuperFast compression mode. See LevelSuperFast below.
  * Added ARM64 decompression assembly.
  * Added `-follow` to mz command to allow reading files while they are being written.
  * Improve default compression.

* [v1.0.0](https://github.com/minio/minlz/releases/tag/v1.0.0)
  * [Initial Release Blog Post](https://blog.min.io/minlz-compression-algorithm/).

# Usage

[![Go Reference](https://pkg.go.dev/badge/minio/minlz.svg)](https://pkg.go.dev/github.com/minio/minlz?tab=subdirectories)
[![Go](https://github.com/minio/minlz/actions/workflows/go.yml/badge.svg)](https://github.com/minio/minlz/actions/workflows/go.yml)

MinLZ can operate on *blocks* up to 8 MB or *streams* with unlimited length.

Blocks are the simplest, but do not provide any output validation. 
Blocks are mainly useful for small data sizes.

Streams are a collection of independent blocks, which each have checksums and EOF checks, 
which ensures against corruption and truncation.

5 compression levels are provided:

* Level -1, "SuperFast": Provides the fastest compression, but at a very reduced compression ratio.
* Level 1, "Fastest": Provides the fastest compression with reasonable compression. 
* Level 2, "Balanced": Provides a good balance between compression and speed. ~50% the speed of the fastest level.
* Level 3, "Smallest": Provides small output, at a fraction of the speed of the levels above.
* Level 8, "Ultra": Provides the smallest output, but is very slow and needs a lot of memory. See "Ultra Levels" below.

Levels 4 to 7 and 9 write SIMD blocks instead. See "SIMD Blocks" below.

A secondary option to control speed/compression is adjusting the block size.
See "Writer Block Size" section below.

## Blocks

MinLZ provides a block encoding interface with blocks up to 8MB.
Blocks do not perform any data integrity check of the content, 
so additional checksum is recommended.

A basic roundtrip looks like this:

```Go
   compressed, err := minlz.Encode(nil, src, minlz.LevelBalanced)
   if err != nil {
       // Handle error
   }
   
    decompressed, err := minlz.Decode(nil, compressed)
    if err != nil {
        // Handle error 
    }
```

In both cases, a destination buffer can be provided, which will be overwritten. 
If the destination buffer is too small, an appropriately sized buffer will be allocated and returned.

It is possible to get the decompressed buffer size by using `minlz.DecodedLen(block []byte) (int, error)`.

You can use the predefined `LevelFastest`, `LevelBalanced` or `LevelSmallest` which correspond to
levels 1,2 and 3 respectively.

MinLZ does not track the compressed size of buffers and the decode input must match the output exactly.
Extra bytes given to decompression will return an error.

It is possible to use `minlz.TryEncode`, which will only return compressed bytes if the output size 
is strictly less than input.
Use `minlz.AppendEncoded` and `minlz.AppendDecoded` to append to existing slices.

## SIMD Blocks

SIMD blocks are a block type added in v1.1 of the format, see [SPEC_SIMD.md](SPEC_SIMD.md).
They store literals and operations in separate Huffman coded streams, laid out so they can be decoded with SIMD.

Compared to MinLZ blocks at the same level, SIMD blocks are typically 17-28% smaller (10-19% on 4KB blocks).
They decode 1.6-2.3x faster on blocks of 256KB and more, and 1.2-1.7x faster on 64KB blocks.
On blocks of 16KB and less they decode at 0.6-1.2x the speed of MinLZ blocks, since each block carries its own Huffman tables.
Compression is about as fast as the MinLZ levels on blocks of 1MB and more, but 0.3-0.6x the speed on 4KB blocks.

SIMD levels pay off for blocks of 64KB and more, for example streams with the default 2MB block size.
For small blocks the MinLZ levels compress faster, and usually decompress faster too.

5 levels write SIMD blocks:

* Level 4, `LevelSuperFastSIMD`: The fastest SIMD compression, at a reduced compression ratio.
* Level 5, `LevelFastestSIMD`: Fast compression with a good compression ratio.
* Level 6, `LevelBalancedSIMD`: A balance between compression and speed. ~50% the speed of level 5.
* Level 7, `LevelSmallestSIMD`: Small output, at a fraction of the speed of the levels above.
* Level 9, `LevelUltraSIMD`: The smallest output, but very slow. See "Ultra Levels" below.

```Go
   compressed, err := minlz.Encode(nil, src, minlz.LevelFastestSIMD)
   if err != nil {
       // Handle error
   }

   // Decode handles both block types.
   decompressed, err := minlz.Decode(nil, compressed)
```

`LevelSIMDDelta` can be added to levels 4 to 6, for example `minlz.LevelBalancedSIMD | minlz.LevelSIMDDelta`.
The first 32 literals of each operation are then stored as the difference to the bytes at the last match offset (see [SPEC_SIMD.md](SPEC_SIMD.md) 4.5).
This mainly helps binary data, like tables of numbers, but makes text larger and costs decompression speed.
Levels 7 and 9 decide this themselves.

SIMD blocks can be used with `Encode`, `TryEncode`, `AppendEncoded`, the decoding functions and streams,
see "Writer Compression Level" below.
Older versions of this package cannot decode SIMD blocks, nor streams written with SIMD levels.

Decompression uses AVX-512 on amd64 CPUs with AVX-512 (F, BW, VL, VBMI, VBMI2), AVX2, BMI2 and POPCNT,
and AVX2 on CPUs with AVX2 and BMI2; arm64 uses NEON. Other platforms use Go.
Huffman coding picks AVX-512, AVX2 or NEON the same way, but also needs POPCNT for AVX2, and AVX-512 VPOPCNTDQ for AVX-512.
SuperFast, Fastest and Balanced SIMD compress with assembly on amd64 and arm64, with the same output as the Go code.
Smallest, Ultra and delta literals use Go.

Each row compares a SIMD level with the MinLZ level of the same name, for example `LevelFastestSIMD` with `LevelFastest`.
Speeds are shown as MinLZ → SIMD, with the SIMD speed relative to MinLZ.
Single core, geometric mean of 14 data sets (logs, JSON, CSV, text, databases, backups, tar files),
split into blocks of each size, on an AMD Ryzen 9 9950X, decompressing SIMD blocks with AVX-512.
All levels except Smallest compress with assembly.

| Level     | Block | Output size |     Compression MB/s |    Decompression MB/s |
|-----------|-------|------------:|---------------------:|----------------------:|
| SuperFast | 4KB   |      -19.4% |   3,057 → 972 (0.3x) |  6,140 → 3,396 (0.6x) |
| SuperFast | 16KB  |      -24.7% | 3,036 → 1,381 (0.5x) |  5,885 → 5,135 (0.9x) |
| SuperFast | 64KB  |      -27.9% | 3,014 → 1,861 (0.6x) |  5,837 → 6,997 (1.2x) |
| SuperFast | 256KB |      -26.6% | 2,657 → 2,249 (0.8x) |  5,655 → 9,203 (1.6x) |
| SuperFast | 1MB   |      -26.4% | 2,690 → 2,440 (0.9x) | 5,656 → 10,129 (1.8x) |
| SuperFast | 8MB   |      -22.4% | 2,434 → 2,502 (1.0x) | 5,837 → 10,864 (1.9x) |

| Level     | Block | Output size |     Compression MB/s |    Decompression MB/s |
|-----------|-------|------------:|---------------------:|----------------------:|
| Fastest   | 4KB   |      -11.0% |   1,488 → 830 (0.6x) |  3,223 → 3,266 (1.0x) |
| Fastest   | 16KB  |      -17.7% | 1,804 → 1,032 (0.6x) |  3,861 → 4,471 (1.2x) |
| Fastest   | 64KB  |      -21.4% | 2,061 → 1,413 (0.7x) |  4,571 → 6,873 (1.5x) |
| Fastest   | 256KB |      -22.0% | 1,949 → 1,687 (0.9x) |  4,562 → 9,094 (2.0x) |
| Fastest   | 1MB   |      -20.1% | 1,874 → 1,784 (1.0x) |  4,507 → 9,747 (2.2x) |
| Fastest   | 8MB   |      -18.8% | 1,805 → 1,793 (1.0x) | 4,631 → 10,070 (2.2x) |

| Level     | Block | Output size |     Compression MB/s |    Decompression MB/s |
|-----------|-------|------------:|---------------------:|----------------------:|
| Balanced  | 4KB   |      -11.0% |   1,082 → 440 (0.4x) |  3,373 → 2,770 (0.8x) |
| Balanced  | 16KB  |      -16.8% |   1,106 → 582 (0.5x) |  3,603 → 4,196 (1.2x) |
| Balanced  | 64KB  |      -18.7% |   1,100 → 776 (0.7x) |  3,920 → 6,605 (1.7x) |
| Balanced  | 256KB |      -18.3% |   1,054 → 888 (0.8x) |  4,031 → 8,936 (2.2x) |
| Balanced  | 1MB   |      -17.3% |   1,002 → 937 (0.9x) |  4,142 → 9,578 (2.3x) |
| Balanced  | 8MB   |      -16.7% |     949 → 953 (1.0x) |  4,430 → 9,977 (2.3x) |

| Level     | Block | Output size |     Compression MB/s |    Decompression MB/s |
|-----------|-------|------------:|---------------------:|----------------------:|
| Smallest  | 4KB   |       -9.9% |       23 → 21 (0.9x) |  3,611 → 2,860 (0.8x) |
| Smallest  | 16KB  |      -16.9% |       50 → 48 (1.0x) |  4,187 → 4,205 (1.0x) |
| Smallest  | 64KB  |      -19.4% |       79 → 78 (1.0x) |  4,681 → 6,682 (1.4x) |
| Smallest  | 256KB |      -19.9% |     103 → 107 (1.0x) |  4,899 → 9,483 (1.9x) |
| Smallest  | 1MB   |      -19.8% |     130 → 140 (1.1x) | 5,201 → 10,498 (2.0x) |
| Smallest  | 8MB   |      -20.1% |     148 → 170 (1.1x) | 5,887 → 11,223 (1.9x) |

## Ultra Levels

`LevelUltra` (8) writes MinLZ blocks and `LevelUltraSIMD` (9) writes SIMD blocks.
They search much harder for matches than Smallest, and pick the combination of matches and literals that codes smallest.
They are meant for data that is compressed once and decompressed many times.

* Output is on average 1-13% smaller than Smallest of the same block type, and the gain grows with the block size:
  matches can reach back to the start of their block, or about 2MB in MinLZ blocks, so use blocks of 2MB or more where possible.
* Compressing blocks of 2MB and more is about 20 times slower than Smallest, and up to 75 times on very compressible data,
  such as logs. Smaller blocks lose less.
* Decompression is about as fast as for Smallest blocks of 256KB and more.
  `LevelUltraSIMD` codes more of a block with Huffman tables, so its blocks of 64KB and less decompress slower.
* Compressing a block of 8MB takes about 90MB of memory with `LevelUltra` and 150MB with `LevelUltraSIMD`,
  besides the buffers of a stream. A `Writer` compresses up to one block more than its concurrency at once.
* `LevelUltraSIMD` blocks are practically never larger than `LevelSmallestSIMD` blocks of the same data.

Each row compares an ultra level with Smallest of the same block type, for example `LevelUltraSIMD` with `LevelSmallestSIMD`.
Single core, geometric mean of 10 files (logs, JSON, CSV, text, a tar file, protobuf and URLs),
the first 8MB of each (2MB for blocks of 64KB and less, 4MB for 256KB blocks), on an AMD Ryzen 9 9950X,
decompressing SIMD blocks with AVX-512.

| Blocks | Block | Output size |  Compression MB/s |      Decompression MB/s |
|--------|-------|------------:|------------------:|------------------------:|
| MinLZ  | 4KB   |       -1.4% | 21 → 17.3 (0.83x) |   4,586 → 4,355 (0.95x) |
| MinLZ  | 16KB  |       -2.7% | 46 → 13.0 (0.28x) |   4,984 → 4,931 (0.99x) |
| MinLZ  | 64KB  |       -4.4% | 74 → 10.8 (0.14x) |   5,468 → 5,594 (1.02x) |
| MinLZ  | 256KB |       -6.4% |  99 → 8.8 (0.09x) |   4,967 → 4,984 (1.00x) |
| MinLZ  | 2MB   |       -9.6% | 139 → 7.2 (0.05x) |   5,550 → 5,998 (1.08x) |
| MinLZ  | 8MB   |      -10.9% | 150 → 6.8 (0.05x) |   5,910 → 6,624 (1.12x) |
| SIMD   | 4KB   |       -3.7% |  20 → 5.2 (0.27x) |   3,305 → 2,108 (0.64x) |
| SIMD   | 16KB  |       -4.2% |  45 → 5.3 (0.12x) |   4,863 → 3,893 (0.80x) |
| SIMD   | 64KB  |       -4.3% |  74 → 9.1 (0.12x) |   8,232 → 7,438 (0.90x) |
| SIMD   | 256KB |       -6.8% | 104 → 8.4 (0.08x) |  10,209 → 9,724 (0.95x) |
| SIMD   | 2MB   |      -11.3% | 150 → 7.1 (0.05x) | 11,638 → 11,861 (1.02x) |
| SIMD   | 8MB   |      -13.5% | 164 → 6.2 (0.04x) | 12,177 → 12,933 (1.06x) |

`mz c -ultra` compresses with `LevelUltraSIMD`, and `mz c -ultra -classic` with `LevelUltra`.

## Tuning Decompression Speed

SIMD blocks can trade a larger output for faster decompression.
Encoder options select the trade: `EncodeOpt` takes them for a block, `Dict.Encode` for a block with a dictionary,
and `WriterEncodeOptions` for a stream.
The options are hints: levels they don't apply to ignore them.
The output stays a regular SIMD block that every decoder of the format reads.

```Go
   compressed, err := minlz.EncodeOpt(nil, src, minlz.LevelBalancedSIMD, minlz.EncoderShapeTables(true), minlz.EncoderSplitLong(1))

   w := minlz.NewWriter(out, minlz.WriterLevel(minlz.LevelBalancedSIMD),
       minlz.WriterEncodeOptions(minlz.EncoderEntropyLimit(2), minlz.EncoderMinMatch(2)))
```

| Option                      | Values | Effect                                                                                     |
|-----------------------------|-------:|--------------------------------------------------------------------------------------------|
| `EncoderShapeTables(true)`  |        | Shapes the Huffman tables to decode faster.                                                |
| `EncoderSplitLong(n)`       |    0-2 | Literal runs and matches of 33-63 bytes (1), or of any length over 32 (2), in parts of 32 bytes. |
| `EncoderMaxLength(n)`       |    0-3 | Literal runs and matches of at most 128 (1), 96 (2) or 64 bytes (3).                       |
| `EncoderEntropyLimit(n)`    |    0-6 | Leaves data that compresses poorly uncompressed, and keeps Huffman tables longer. 6 compresses with matches only. |
| `EncoderMinMatch(n)`        |    0-5 | Matches of at least 5 bytes, and 6 from 1KB back (1), or of 6, 8, 10 or 12 bytes, 2 less where they repeat the last offset. |
| `EncoderOpCost(n)`          |    0-4 | Smallest and Ultra take fewer, longer matches.                                             |
| `EncoderNoOverlap(n)`       |    0-3 | Splits matches that overlap their own output at offsets below 16 (1), 32 (2) or 64 (3): the copy sizes of NEON, AVX2 and AVX-512. |
| `EncoderNearAlign(true)`    |        | Balanced, Smallest and Ultra avoid matches that some CPUs wait for, such as Neoverse V2-V3. |
| `EncoderLimitBackRef(n)`    |    0-3 | Matches from at most 1MB (1), 256KB (2) or 64KB (3) back.                                  |
| `EncoderDelta(false)`       |        | Smallest and Ultra don't store literals as differences, which decode slower.              |
| `EncoderBigChunks(true)`    |        | Chunks of up to 65535 operations instead of 32768.                                         |
| `EncoderSmallChunks(true)`  |        | Chunks of up to 16384 operations instead of 32768.                                         |
| `EncoderLiteralsOnly(true)` |        | Stores every byte as a literal, with no matches: very fast to compress, but much larger.  |

The options on their own at `LevelBalancedSIMD`, against no options, measured on a Ryzen 9 9950X in blocks of 1MB.
Each number is the geometric mean over 20 inputs, 256MB of each: text, logs, JSON, CSV, databases, binaries and images.

| Option                      |    Size | Decompression, AVX-512 | Decompression, AVX2 |
|-----------------------------|--------:|-----------------------:|--------------------:|
| `EncoderBigChunks(true)`    |  +0.04% |                  +1.6% |               +0.7% |
| `EncoderEntropyLimit(1)`    |  +0.09% |                  +0.8% |               +1.4% |
| `EncoderShapeTables(true)`  |  +0.14% |                  +3.9% |               +4.4% |
| `EncoderNearAlign(true)`    |  +0.20% |                  +0.8% |               -0.1% |
| `EncoderMinMatch(1)`        |  +0.40% |                  +2.0% |               +3.3% |
| `EncoderNoOverlap(1)`       |  +0.51% |                  -0.5% |               +0.9% |
| `EncoderNoOverlap(2)`       |  +0.56% |                  -0.8% |               +1.5% |
| `EncoderNoOverlap(3)`       |  +0.60% |                  -0.6% |               +2.3% |
| `EncoderEntropyLimit(2)`    |  +0.98% |                  +3.3% |               +4.9% |
| `EncoderSplitLong(1)`       |  +1.07% |                  +2.4% |               +5.9% |
| `EncoderMinMatch(2)`        |  +1.14% |                  +3.2% |               +4.4% |
| `EncoderMaxLength(3)`       |  +2.01% |                  +2.7% |               -3.8% |
| `EncoderSplitLong(2)`       |  +3.34% |                  +9.6% |               +7.0% |
| `EncoderMinMatch(3)`        |  +4.68% |                 +10.5% |              +10.0% |
| `EncoderEntropyLimit(3)`    |  +5.00% |                  +7.9% |              +11.4% |
| `EncoderMinMatch(4)`        |  +8.29% |                 +20.7% |              +15.8% |
| `EncoderEntropyLimit(4)`    | +11.15% |                 +12.7% |              +17.5% |
| `EncoderMinMatch(5)`        | +12.60% |                 +27.6% |              +18.8% |
| `EncoderEntropyLimit(5)`    | +20.59% |                 +16.4% |              +24.2% |
| `EncoderEntropyLimit(6)`    | +29.82% |                 +19.7% |              +28.7% |

`EncoderNoOverlap(1)` is for NEON, which this CPU doesn't have.

`EncoderEntropyLimit(1)` is for data whose literals hardly compress, such as columns of random binary IDs: on such
columns, it decompresses 75% faster with AVX2 and 55% faster with AVX-512, for +0.5% in size.
At `LevelUltraSIMD`, `EncoderOpCost` gives the most: step 1 decompresses 8.5% faster at the same size,
step 2 15% faster for +0.65%, and step 3 21% faster for +4.3%.
`EncoderNearAlign` is for CPUs that wait for such matches: on a Graviton5 (Neoverse V3), it decompresses silesia.tar
6.6% faster at `LevelSmallestSIMD` for +0.78%, and 7.9% faster at `LevelUltraSIMD` for +1.74%.
`EncoderNoOverlap(3)` costs 0.04-0.60% in size, and decompresses 2-4% faster with AVX2 at SuperFast to Smallest,
and 1-1.5% faster with AVX-512 at SuperFast and Fastest.

How much each option gains depends on the data and the CPU: an option that decodes 30% faster on one input can be
slower on another, and AVX2 and AVX-512 decoders react differently to the same option.
Options don't add up either: two options together can gain less than each alone.

<details>
  <summary>Finding the options for your data with <code>mz tune</code></summary>

`mz tune` finds the options and block size that decompress your data fastest for their size, on the CPU it runs on:

```
mz tune [options] <input...>
```

For example, on silesia.tar on a Ryzen 9 9950X, which took 15 minutes:

```
$ mz tune silesia.tar
Tuning on 128.00 MiB of silesia.tar, in blocks of 8M down to 1M. Decoders: AVX-512.
Keep the machine otherwise idle until tuning is done: other work skews the timings.

level 2, step 1a: shape, size +0.22%, decode +4.8% (+0.22%, +4.8% this step)
level 2, step 1b: split=1, size +0.50%, decode +3.5% (+0.50%, +3.5% this step)
level 2, step 2a (from 1b): split=1,bigchunks, size +0.61%, decode +6.5% (+0.11%, +2.9% this step)
level 2, step 2b: split=1,shape, size +0.73%, decode +7.7% (+0.23%, +4.0% this step)
...

level      size    +size          decode  +decode      encode  -bs  -enc.opts
2        32.89%   +0.00%       7771 MB/s    +0.0%    386 MB/s   8M  (none)
2        32.96%   +0.22%       8207 MB/s    +5.6%    477 MB/s   8M  shape
2        33.13%   +0.73%       8342 MB/s    +7.3%    366 MB/s   8M  split=1,shape
2        33.51%   +1.89%       9209 MB/s   +18.5%    307 MB/s   8M  split=2,near,shape
2        34.02%   +3.45%       9492 MB/s   +22.1%    301 MB/s   8M  split=2,near,shape,minmatch=1,bigchunks
2        34.65%   +5.37%      10185 MB/s   +31.1%    345 MB/s   8M  split=2,ent=2,near,shape,minmatch=1,bigchunks
2        38.07%  +15.78%      11992 MB/s   +54.3%    333 MB/s   8M  split=2,ent=3,near,shape,backref=2,minmatch=2,bigchunks
2        42.24%  +28.44%      13748 MB/s   +76.9%    349 MB/s   8M  split=2,ent=4,near,shape,backref=2,minmatch=3,bigchunks
2        48.62%  +47.85%      16989 MB/s  +118.6%    224 MB/s   4M  split=2,ent=5,near,minmatch=4,bigchunks

To use a row, copy its last column into mz c, leaving -enc.opts out for (none), for example:
$ mz c -2 -bs=8M -enc.opts=split=1,shape silesia.tar
```

It takes the first 128MB of the input (`-sample`, 0 for all of it) and, for each level, starts without options in
blocks of `-bs` (8MB). It then takes one step at a time: an option step, or half the block size, down to `-bs.min` (1MB).
Each step is the one that gains the most decompression speed for its size, timed against the step before,
until no step gains `-min` percent (2). A step that gains it, or nearly does, is timed again at once, in `-passes` (2)
in all, each keeping its best speed, as the best of many timings is often a lucky one.
It also drops options that stopped paying, and follows the best `-beam` (2) combinations at a time.
Their lines name them 1a, 1b and so on: `step 2a (from 1b)` continues 1b, and a step without `from` continues the one
of its letter. When it stops, it says why: no step gained `-min` percent (with the most one did), or the steps that did
didn't when timed again (with both timings), and whether steps were left out by `-max`.

At the end it times the encodings that no other beats on both size and speed again, and prints the fastest
within a size cost over the smallest of 0.25, 0.5, 1, 2, 4, 8, 16 and 32% and `-max` (50%).
The first row can already carry options, where they make the output smaller.
`+size` and `+decode` are against the level without options (the smallest, with more levels), also when it isn't a row.
Of encodings with the same output, it shows the one with the fewest options.
Ctrl-C stops the search and prints the table of the steps taken so far; a second Ctrl-C exits.
Leave the machine otherwise idle while it runs: other work skews the timings.

Each row is a complete setting: use the level, `-bs` and `-enc.opts` of a row with `mz c`, without `-enc.opts` for `(none)`, for example
`mz c -2 -bs 2M -enc.opts=split=1,maxlen=3,shape file`, or the matching options in Go.

| Option     | Default | Meaning                                                                                              |
|------------|---------|------------------------------------------------------------------------------------------------------|
| `-level`   | 2       | Levels to tune: xfast, 1, 2, 3 or ultra, comma-separated, as the options of `mz c`.                  |
| `-bs`      | 8M      | The largest block size.                                                                              |
| `-bs.min`  | 1M      | The smallest block size to try.                                                                      |
| `-sample`  | 128M    | How much of the input to tune on. 0 takes all of it.                                                 |
| `-tiers`   |         | Decoders to time: avx512, avx2. By default the one this CPU uses.                                    |
| `-min`     | 2       | The least decompression speed gain in percent a step must give.                                      |
| `-max`     | 50      | The largest size increase in percent to try.                                                         |
| `-time`    | 125ms   | The least time of each timing sample. Longer is more precise.                                        |
| `-passes`  | 2       | Times a step that gains `-min`, or nearly does, is timed. 1 times each step once.                    |
| `-beam`    | 2       | Combinations to climb from at a time. More can find options that only pay together, in more time.    |
| `-cpu`     | all     | Threads to compress with.                                                                            |
| `-all`     |         | Print every encoding that no other beats, not only the fastest within each size cost.                |
| `-q`, `-v` |         | Don't print progress, or print every step tried.                                                     |

Speeds are per thread: decompression is timed on one, and compression sums the time of its threads.
Data decompressed on other CPUs may favor other options:
`-tiers avx512,avx2` tunes for both amd64 decoders.

The options as `-enc.opts` keys: `noov=0-3`, `split=0-2`, `maxlen=0-3`, `ent=0-6`, `opcost=0-4`, `near`, `shape`,
`backref=0-3`, `minmatch=0-5`, `nodelta`, `bigchunks`, `smallchunks` and `lits`. A key alone is step 1.
Of `bigchunks` and `smallchunks`, the last applies.

</details>

## Streams

Streams provide much more safety and allow for unlimited length encoding, 
as well as seeking and concurrent encoding/decoding.

Generally, you do not need buffering on the input or output side as reads and writes 
are done in rather big blocks. 
Reading and writing data on streams are buffered, 
and only non-concurrent will block for input/output.    

When dealing with many streams, it is recommended to re-use the Readers and Writers.
If you are dealing with short streams, consider limiting the concurrency, so 
`block_size * concurrency` doesn't exceed the expected stream size.

### Encoding

Streams are the recommended way to use MinLZ.
They provide end-to-end validation against corruption and truncation.

```Go
    // Create a new stream encoder.
    // The encoder will write to the provided io.Writer.
    enc := minlz.NewWriter(output)
	
	// We defer a call to Close.
	// This will flush any pending data and indicate we have reached the end of the stream.
	defer enc.Close()

	// Write data to the encoder.
	// The encoder will write the compressed data to the underlying io.Writer.
	js := json.NewEncoder(enc)
	err := js.Encode(data)
```

Encoders can be reused by calling `Reset` on them with another output.
This will reset the encoder to its initial state.

The encoder supports the [io.ReaderFrom](https://pkg.go.dev/io#ReaderFrom) interface, 
which can be used for encoding data from an io.Reader. 
This will typically be faster than writing data to the encoder, since it avoids a memory copy.

If you have a single big buffer to encode, you can use the `EncodeBuffer([]byte) error` 
to encode it. This will encode the buffer with minimal overhead.
If you plan to do multiple writes, use the regular `Write` function.

### Options

There are various options that can be set on the stream encoder.
This can be used to control resource usage on compression and some aspects of decompression.
If invalid options are set, the encoder will return an error when used.

We will cover the most common options here. Refer to the godoc for a complete list.

#### Writer Compression Level 

The `WriterLevel` option controls the compression level of the stream encoder.

You can use the predefined `LevelFastest`, `LevelBalanced` or `LevelSmallest` which correspond to 
levels 1,2 and 3 respectively.

Setting level 0 will disable compression and write the data as an uncompressed stream.

The default level is `LevelBalanced`.

Typical speeds are `LevelFastest` is 2x the speed of `LevelBalanced` 
and `LevelSmallest` is at least an order of magnitude slower.

The SIMD levels `LevelSuperFastSIMD`, `LevelFastestSIMD`, `LevelBalancedSIMD`, `LevelSmallestSIMD` and `LevelUltraSIMD`,
the first three optionally with `LevelSIMDDelta`, write SIMD blocks. See "SIMD Blocks" above.
Blocks that don't compress are stored uncompressed, as with the other levels.

SIMD blocks are stored as chunk type 0x10. Instead of a CRC32C they are checked with
a 64 bit XXH3 hash of the uncompressed data. `ReaderIgnoreCRC` also skips this check.

The stream identifier of a stream written with a SIMD level has a flag (bit 6) set.
Decoders without SIMD support reject the stream at once, instead of failing at the first SIMD block.
Sidecars of these streams have the flag too.
Decoders reject SIMD blocks in streams without the flag.

### LevelSuperFast

Furthermore `LevelSuperFast` is provided. This compression mode is aimed purely at reducing
slowdown when compressing hard-to-compress data. In practice that is short matches.

The compression ratio can greatly suffer in this mode, but in these cases it can be faster.
So if you have a very high throughput (> 1GB/core/s) and a time-sensitive use case, 
this can be used to ensure the compression doesn't take too much longer on this content.

For these cases the speed difference can be *up to* 2x over `LevelFastest`, but also with a
much worse compression ratio. 
However, most often it will be around 15% faster with a similar drop in the compression ratio.

Typically, the performance difference will also be the same for decompression.  

#### Writer Block Size

The `WriterBlockSize` allows to set the maximum size of each block on the stream encoder.
The blocksize - rounded up to a power of 2 - is communicated in the stream, and 
the decoder will use this to allocate memory during decompression.

Smaller blocks will take up less memory on both compression and decompression, 
but will result in a larger output. 

Block size further allows trading off speed vs. size; Here is a sample chart of how 
speed and block size can correlate, using the fastest encoder setting:

| Block Size | Output Size   | E MB/s | Size | E Speed | D Speed |
|------------|---------------|--------|------|---------|---------|
| 8MB        | 840,198,535   | 6419   | 100% | 100%    | 100%    |
| 4MB        | 862,923,396   | 8470   | 103% | 132%    | 124%    |
| 2MB        | 921,750,327   | 9660   | 110% | 150%    | 131%    |
| 1MB        | 950,153,883   | 10407  | 113% | 162%    | 125%    |
| 512KB      | 1,046,061,990 | 11459  | 125% | 179%    | 113%    |

Input is a `3,325,605,752` byte [CSV file](https://files.klauspost.com/compress/nyc-taxi-data-10M.csv.zst)
compressed on a 16 core CPU.

The actual scaling mostly depends on the amount of CPU L2 cache (speed) 
and the nature of the compressed data (size). 

Decompression speed is affected similarly, but less predictably, 
since it is more likely to be limited by memory throughput, 
and larger output also tends to affect it more negatively.

If your software is very sensitive to GC stoppages, also note that with assembly 
single block de/compression cannot be pre-empted, so stop-the-world events may take 
longer on bigger blocks.

The default block size is 2 MB.

SIMD levels gain the most from larger blocks, see the tables in "SIMD Blocks".

#### Writer Concurrency

The `WriterConcurrency` option allows setting the number of concurrent blocks that can be compressed.
Higher concurrency will increase the throughput of the encoder, but will also increase memory usage. 

If `WriterConcurrency(1)` is used no async goroutines will be used and the encoder will run in the calling goroutine.

The default concurrency is `GOMAXPROCS`.

### Decoding

Decoding streams mostly just involves sending the compressed stream to a Reader.

Anything accepting an `io.Reader` as input will then be able to read the decompressed data.

```Go
	// Create a new stream decoder. 
	// The encoder will read from the provided io.Reader.
	dec := minlz.NewReader(input)
	
	// Read decompressed input.
	js := json.NewDecoder(dec)
	err := js.Decode(&data)
```

If you would like the output to be written to an `io.Writer`, the easiest is to use
the `WriteTo` functionality.

```Go
	// Our input and output
	in, _ := os.Create("input.mz")
	out, _ := os.Create("output.txt")
	
	// Create a new stream decoder
	dec := minlz.NewReader(in)

	// Write all decompressed data to output
	n, err := dec.WriteTo(out)
	fmt.Println("Wrote", n, "bytes. Error:", err)
```

The `DecodeConcurrent` has similar functionality to `WriteTo`, but allows specifying the concurrency.
`WriteTo` uses `runtime.NumCPU()` concurrent decompressors, and `DecodeConcurrent` with a concurrency of 0 or less
uses `runtime.NumCPU()` or `runtime.GOMAXPROCS`, whichever is lower, and at most 8.
Besides offering higher throughput using `DecodeConcurrent` will also make input reads async when used. 

To decompress into memory, `(*Reader).AppendTo(dst []byte, max int64, concurrent int)` decodes the rest of a stream
and appends it to `dst`, decoding blocks concurrently straight into `dst`.
It cannot continue from a block that `Read` has returned only part of, so use it on a new or `Reset` Reader.
When the compressed stream is in memory, `AppendDecompressed(dst, src []byte, max int64, concurrent int, opts ...ReaderOption)`
does the same without a `Reader`, and is the fastest way to decompress a stream.
Both return `ErrTooLarge` if the output would be larger than `max` bytes; a negative `max` means no limit.
On an error, `dst` holds every block before the one that failed.

For memory-sensitive systems, the maximum block size can be set below 8MB. For this use the `ReaderMaxBlockSize(int)`
option.
Decoding SIMD blocks also keeps about 480KB per concurrent decoder, plus a literal buffer of up to the block size.

#### Skipping and Seeking

Streams can be skipped forward by calling `(*Reader).Skip(n int64) error`.
This will skip forward in the stream by `n` bytes. 
Intermediate blocks be read, but will not be decompressed unless the skip ends inside the block.

Full random seeking is supported by using an *index*. An index can be created when the stream is encoded.
The index can either be added to the stream or stored separately. 
For existing streams the `IndexStream(r io.Reader) ([]byte, error)` function can be used to create an index.

To add an index at the end of streams, use the `WriterAddIndex()` option when creating the writer, 
then the index will be added to the stream when it is closed.
To keep the index separate, use the `(*Writer).CloseIndex() ([]byte, error)` method to retrieve 
the index when finishing a stream.

To get a fully seekable reader use `(*Reader).ReadSeeker(index []byte) (*ReadSeeker, error)`.
The returned reader will implement `io.Seeker`, `io.ReaderAt` in addition to the existing `Reader` methods
and can be used to seek to any position in the stream.

If an index is not provided in the call, the reader will attempt to read the index from the end of the stream.
If the input stream does not support `io.Seeker` an error will be returned.

## Custom User Data

Streams can contain user-defined data, that isn't part of the stream. 
Each "chunk" has an ID, which allows for processing of different types.

This data can either be "skippable" - meaning it is ignored if the user hasn't provided a handler for these.
If the chunk is non-skippable, the encoder will error out if this chunk isn't handled by the user.
`IndexStream`, searching, and building or extracting sidecars take no handlers, so they return an error on non-skippable chunks.

`MinUserSkippableChunk` is the minimum chunk id with user data and `MaxUserSkippableChunk` is the maximum.

`MinUserNonSkippableChunk` is the minimum ID that will not automatically be skipped if unhandled by the user. 
Finally `MaxUserNonSkippableChunk` is the final ID that can be used for this.

The custom data will not be compressed or modified in any way.

```go
func ExampleWriterAddUserChunk() {
	var buf bytes.Buffer
	w := minlz.NewWriter(&buf)
	// Add a skippable chunk
	w.AddUserChunk(minlz.MinUserSkippableChunk, []byte("Chunk Custom Data"))
	// Write content to stream.
	w.Write([]byte("some data"))
	w.Close()

	// Read back what we wrote.
	r := minlz.NewReader(&buf)
	r.SkippableCB(minlz.MinUserSkippableChunk, func(sr io.Reader) error {
		b, err := io.ReadAll(sr)
		fmt.Println("Callback:", string(b), err)
		return err
	})

	// Read stream data
	b, err := io.ReadAll(r)
	fmt.Println("Stream data:", string(b))

	//OUTPUT:
	//Callback: Chunk Custom Data <nil>
	//Stream data: some data
}
```

The maximum single chunk size is 16MB, but as many chunks as needed can be added.

## Block Search Tables

MinLZ streams can include optional per-block hash tables that enable fast pattern
searching without decompressing every block. Blocks that definitely don't contain the
search pattern are skipped entirely.

```go
// Compression: add search tables.
cfg := minlz.NewSearchTableConfig() // matchLen defaults to 6
w := minlz.NewWriter(output, minlz.WriterSearchTable(cfg))
```

```go
// Searching: skip non-matching blocks automatically.
searcher := minlz.NewBlockSearcher(input)
err := searcher.Search([]byte("pattern"), func(r minlz.SearchResult) error {
    fmt.Printf("match at stream offset %d\n", r.StreamOffset)
    return nil
})
```

Prefix filtering can reduce table size by only indexing positions after specific bytes
(e.g. `"` and `:` for JSON). See [SEARCH.md](SEARCH.md) for parameter tuning, prefix
configuration, API details, and CLI usage.

## Dictionaries

A dictionary holds data that blocks refer to, so they compress better, most of all small ones.
See [DICTIONARIES.md](DICTIONARIES.md) for a guide: when dictionaries help, how to build good ones, and how to use them.
It holds content that blocks copy from as if it came just before them,
and it can hold a phrase book of strings that blocks copy by number,
and for SIMD levels, tables that blocks can use instead of including their own.

Build dictionaries from samples of the data they will compress.
A dictionary works at every level, but compresses best at the level it was built for,
so `BuildDicts` builds one for each level you ask for:

```Go
	// samples are records like those the dictionary will compress.
	builds, err := minlz.BuildDicts(samples, []int{minlz.LevelBalanced})
	if err != nil {
		return err
	}
	b := builds[0]
	fmt.Printf("Test samples: %d bytes without the dictionary, %d with it\n", b.Without, b.Size)
	dict := b.Dict

	// Save the dictionary, and load it again later.
	err = os.WriteFile("records.mzd", dict.Bytes(), 0o644)
	...
	dict, err = minlz.ParseDict(data)
```

A quarter of the samples, picked at random but the same each time, tests the dictionaries and is not used to build them,
so the result estimates what to expect on new data. The builder also uses them to choose between options,
so for a final number, test on data that wasn't among the samples.
`BuildStreamDicts` builds dictionaries for a stream, cut into blocks as the Writer will cut it when the dictionary content
takes the size that `DictBuildContentSize` allows. A smaller content, as on repetitive data, gives the Writer larger blocks.
`NewDict` makes a dictionary of content only, for example the content of a zstd or S2 dictionary.

A dictionary can be used by any number of goroutines at once.

### Blocks with a Dictionary

```Go
	compressed, err := dict.Encode(nil, record, minlz.LevelBalanced)
	...
	record, err = dict.Decode(nil, compressed)
```

Decoding needs the dictionary that the block was encoded with.
Use the slice that `Decode` returns: it may not start at `dst[0]`.

### Streams with a Dictionary

`WriterDict` includes the dictionary in the stream, so readers need nothing else.
`WriterDictID` only names the dictionary by its ID, so readers must be given it:

```Go
	w := minlz.NewWriter(output, minlz.WriterDictID(dict))
	...
	r := minlz.NewReader(input, minlz.ReaderDicts(dict))
```

`ReaderDictResolver` can look up dictionaries by ID instead.
A reader without a dictionary that a stream needs returns a `DictMissingError` with its ID.
With a dictionary, blocks hold the block size minus the content size of the dictionary.

### Dictionary IDs

A dictionary is identified by a 64 bit hash of it.
IDs are not globally unique: among n different dictionaries, two share an ID with
a probability of about n²/2⁶⁵. So don't mix more dictionaries than needed in one context,
such as those given to one reader.
The hash is not cryptographic either, so an ID doesn't prove where a dictionary came from.

## Build Tags

The following build tags can be used to control which speed improvements are used:

* `noasm` disables all assembly.
* `nounsafe` disables all use of unsafe package.
* `purego` disables assembly and unsafe usage.  

Using assembly/non-assembly versions will often produce slightly different output.
SIMD levels produce the same output either way.

We will support 2 releases prior to current Go release version.  

This package has been extensively fuzz tested to ensure that no data input can cause 
crashes or excessive memory usage.

When doing fuzz testing, use `-tags=nounsafe`. Non-assembly functions will also be tested, 
but for completeness also test with `-tags=purego`.

<details>
  <summary>Generating the assembly, for changes to this package</summary>

Most of the amd64 and arm64 assembly is generated: the `_generate` module holds avo
programs (`gen.go` for the block encoders and decoders, `gen-simd.go` and
`gen-simd-enc.go` for the SIMD blocks, and `pivco`) that emit the committed `.s` files
and their Go stubs. `simdneon` writes its `.s` files as text and no stubs: their Go
prototypes, in `decode_arm64.go`, are hand-written. So are `decode-simd_arm64.s`,
`search_asm_amd64.s`, `search_asm_arm64.s` and `internal/pivco/kernel/neon_arm64.s`,
which are edited directly.

To change a generated encoder or decoder, change its algorithm in `_generate` as well
as in the Go version, then run `go generate ./...` inside `_generate` and commit all the
files it changes, including any Go stubs. CI regenerates and fails when anything is left
uncommitted.
The golden digests that pin encoder output (`TestEncodeAsmGolden`) are recorded on
amd64; regenerate them on amd64 rather than weakening the test. The SIMD parsers are
held to byte-identical output between Go and assembly by their tests; the plain block
encoders are independent implementations that may legitimately disagree.

</details>

# Performance

## BLOCKS

Individual block benchmarks should be considered carefully - and can be hard to generalize, 
since they tend to overemphasize specific characteristics of the content.

Therefore, it will be easy to find counter-examples to the benchmarks, where specific patterns suit a 
specific compressor better than others. 
We present a few examples from the [Snappy benchmark set](https://github.com/google/snappy/tree/main/testdata).
As a benchmark, this set has an over-emphasis on text files.

Blocks are compressed/decompress using 16 concurrent threads on an AMD Ryzen 9 3950X 16-Core Processor.
Click below to see some sample benchmarks compared to Snappy and LZ4:

### Protobuf Sample


| Compressor    | Size    | Comp MB/s | Decomp MB/s | Reduction % |
|---------------|---------|----------:|-------------|-------------|
| MinLZ 1       | 17,613  |    27,837 |     116,762 | 85.15%      |
| MinLZ 1 (Go)  | 17,479  |    22,036 |      61,652 | 85.26%      |
| MinLZ 2       | 16,345  |    12,797 |     103,100 | 86.22%      |
| MinLZ 2 (Go)  | 16,345  |     9,732 |      52,964 | 86.22%      |
| MinLZ 3       | 14,766  |       210 |     126,385 | 87.55%      |
| MinLZ 3 (Go)  | 14,766  |           |      68,411 | 87.55%      |
| Snappy        | 23,335  |    24,052 |      61,002 | 80.32%      |
| Snappy (Go)   | 23,335  |    10,055 |      35,699 | 80.32%      |
| LZ4 0         | 18,766  |    12,649 |     137,553 | 84.18%      |
| LZ4 0 (Go)    | 18,766  |           |      64,092 | 84.18%      |
| LZ4 9         | 15,844  |    12,649 |     139,801 | 86.64%      |
| LZ4 9 (Go)    | 15,844  |           |      66,904 | 86.64%      |
| MinLZ -1      | 19,889  |    ------ |     ------- | 83.23%      |
| MinLZ -1 (Go) | 19,218  |    ------ |     ------- | 83.74%      |

![Compression vs Size](img/pb-block.png)

Source file: https://github.com/google/snappy/blob/main/testdata/geo.protodata


### HTML Sample

<details>
  <summary>Click To See Data + Charts (102,400 bytes input)</summary>

| Compressor    | Size   | Comp MB/s | Decomp MB/s | Reduction % |
|---------------|--------|----------:|-------------|-------------|
| MinLZ 1       | 20,184 |    17,558 | 82,292      | 80.29%      |
| MinLZ 1 (Go)  | 19,849 |    15,035 | 32,327      | 80.62%      |
| MinLZ 2       | 17,831 |     9,260 | 58,432      | 82.59%      |
| MinLZ 2 (Go)  | 17,831 |     7,524 | 25,728      | 82.59%      |
| MinLZ 3       | 16,025 |       180 | 80,445      | 84.35%      |
| MinLZ 3 (Go)  | 16,025 |           | 33,382      | 84.35%      |
| Snappy        | 22,843 |    17,469 | 44,765      | 77.69%      |
| Snappy (Go)   | 22,843 |     8,161 | 21,082      | 77.69%      |
| LZ4 0         | 21,216 |     9,452 | 101,490     | 79.28%      |
| LZ4 0 (Go)    | 21,216 |           | 40,674      | 79.28%      |
| LZ4 9         | 17,139 |     1,407 | 95,706      | 83.26%      |
| LZ4 9 (Go)    | 17,139 |           | 39,709      | 83.26%      |
| MinLZ -1      | 23,487 |    ------ | -------     | 77.06%      |
| MinLZ -1 (Go) | 22,911 |    ------ | -------     | 77.63%      |

![Compression vs Size](img/html-block.png)

Source file: https://github.com/google/snappy/blob/main/testdata/html

</details>

### URL List Sample

<details>
  <summary>Click To See Data + Charts (702,087 bytes input)</summary>

| Compressor   | Size    | Comp MB/s | Decomp MB/s | Reduction % |
|--------------|---------|----------:|-------------|-------------|
| MinLZ 1      | 268,803 |     9,774 |      30,961 |      61.71% |
| MinLZ 1 (Go) | 260,937 |     7,935 |      17,362 |      62.83% |
| MinLZ 2      | 230,280 |     5,197 |      26,871 |      67.20% |
| MinLZ 2 (Go) | 230,280 |     4,280 |      13,926 |      67.20% |
| MinLZ 3      | 207,303 |       226 |      28,716 |      70.47% |
| MinLZ 3 (Go) | 207,303 |           |      15,256 |      70.47% |
| Snappy       | 335,492 |     9,398 |      24,207 |      52.22% |
| Snappy (Go)  | 335,492 |     4,683 |      12,359 |      52.22% |
| LZ4 0        | 299,342 |     4,462 |      51,220 |      57.36% |
| LZ4 0 (Go)   | 299,342 |           |      23,242 |      57.36% |
| LZ4 9        | 252,182 |       638 |      45,295 |      64.08% |
| LZ4 9 (Go)   | 252,182 |           |      16,240 |      64.08% |

![Compression vs Size](img/urls-block.png)

Source file: https://github.com/google/snappy/blob/main/testdata/urls.10K

</details>

### Serialized GEO data Sample

<details>
  <summary>(184,320 bytes input)</summary>

| Compressor   | Size   | Comp MB/s | Decomp MB/s | Reduction % |
|--------------|--------|----------:|-------------|-------------|
| MinLZ 1      | 63,595 |     8,319 |      26,170 |      65.50% |
| MinLZ 1 (Go) | 62,087 |     7,601 |      12,118 |      66.32% |
| MinLZ 2      | 54,688 |     5,932 |      24,688 |      70.33% |
| MinLZ 2 (Go) | 52,752 |     4,690 |      10,566 |      71.38% |
| MinLZ 3      | 46,002 |       230 |      28,083 |      75.04% |
| MinLZ 3 (Go) | 46,002 |           |      12,877 |      75.04% |
| Snappy       | 69,526 |    10,198 |      19,754 |      62.28% |
| Snappy (Go)  | 69,526 |     5,031 |       8,712 |      62.28% |
| LZ4 0        | 66,506 |     5,355 |      45,305 |      63.92% |
| LZ4 0 (Go)   | 66,506 |           |      15,757 |      63.92% |
| LZ4 9        | 50,439 |        88 |      52,877 |      72.64% |
| LZ4 9 (Go)   | 50,439 |           |      18,171 |      72.64% |

![Compression vs Size](img/geo-block.png)

Source file: https://github.com/google/snappy/blob/main/testdata/kppkn.gtb

</details>

In overall terms, we typically observe that:

* The fastest mode typically beats LZ4 both in speed and output size.
* The fastest mode is typically equal to Snappy in speed, but significantly smaller.
* The "balanced" mode typically beats the best possible LZ4 compression, but much faster.
* Without assembler MinLZ is mostly the fastest option for compression.
* LZ4 is decompression speed king.
* Snappy decompression is usually slowest — especially without assembly.

We encourage you to do your own testing with realistic blocks.

You can use `λ mz c -block -classic -bench=10 -verify -cpu=16 -1 file.ext` with our commandline tool to test speed of block encoding/decoding.
Leave out `-classic` to test SIMD blocks.

### Visualizer

You can visualize individual blocks using our [block visualizer](https://minlz.klauspost.com/).

## STREAMS

For fair stream comparisons, we run each encoder at its maximum block size
or max 4MB, while maintaining independent blocks where it is an option.
We use the concurrency offered by the package.

This means there may be further speed/size tradeoffs possible for each, 
so experiment with fine-tuning for your needs.

Streams are compressed with 16 threads on an AMD Ryzen 9 9950X 16-Core Processor.
MinLZ rows are the classic levels of v1.2.1, MinLZ SIMD rows the SIMD levels of v1.3.0.
The Ultra rows (`LevelUltra`, `LevelUltraSIMD`) were measured later, with each thread on its own core.
Measured that way, MinLZ 3 compresses the JSON stream at about 1,300 MiB/s.

Decompression is single-threaded. Gzip is pgzip, which inflates in one goroutine with read-ahead.
With 16 threads MinLZ, S2 and LZ4 streams all decompress at 8,000-13,000 MiB/s, limited by memory bandwidth.

### JSON Stream

Input Size: 6,273,951,764 bytes

| Compressor       | Speed MiB/s |          Size | Reduction | Dec MiB/s |
|------------------|------------:|--------------:|----------:|----------:|
| MinLZ 1          |      20,829 |   944,744,935 |    84.94% |     4,183 |
| MinLZ 2          |      11,570 |   888,075,500 |    85.85% |     3,882 |
| MinLZ 3          |         752 |   760,347,482 |    87.88% |     4,802 |
| MinLZ Ultra      |         115 |   709,737,820 |    88.69% |     4,069 |
| MinLZ SIMD 1     |      20,436 |   755,828,965 |    87.95% |     6,695 |
| MinLZ SIMD 2     |      11,446 |   727,552,584 |    88.40% |     6,676 |
| MinLZ SIMD 3     |       1,185 |   620,265,897 |    90.11% |     7,645 |
| MinLZ SIMD Ultra |         110 |   567,719,843 |    90.95% |     6,659 |
| S2 Default       |      20,900 | 1,041,700,255 |    83.40% |     3,414 |
| S2 Better        |      12,034 |   944,872,699 |    84.94% |     3,348 |
| S2 Best          |         950 |   826,384,742 |    86.83% |     3,750 |
| LZ4 Fastest      |       9,788 | 1,274,297,625 |    79.69% |     4,117 |
| LZ4 Best         |       2,100 | 1,091,826,458 |    82.60% |     4,252 |
| Snappy           |       1,488 | 1,525,176,492 |    75.69% |     2,557 |
| Gzip L5          |       4,891 |   938,779,472 |    85.04% |       899 |

![Compression vs Size](img/json-v1-comp.png)
![Decompression Speed](img/json-v1-decomp.png)

Source file: https://files.klauspost.com/compress/github-june-2days-2019.json.zst


### CSV Stream

<details>
  <summary>Click To See Data + Charts</summary>

Input Size: 3,325,605,752 bytes

| Compressor       | Speed MiB/s |          Size | Reduction | Dec MiB/s |
|------------------|------------:|--------------:|----------:|----------:|
| MinLZ 1          |      10,665 |   906,259,396 |    72.75% |     2,342 |
| MinLZ 2          |       7,376 |   761,034,455 |    77.12% |     2,580 |
| MinLZ 3          |         484 |   642,900,085 |    80.67% |     3,036 |
| MinLZ Ultra      |          52 |   581,625,193 |    82.51% |     2,570 |
| MinLZ SIMD 1     |      10,674 |   676,370,562 |    79.66% |     5,462 |
| MinLZ SIMD 2     |       5,064 |   605,187,097 |    81.80% |     5,518 |
| MinLZ SIMD 3     |         559 |   513,043,373 |    84.57% |     6,223 |
| MinLZ SIMD Ultra |          47 |   459,227,018 |    86.19% |     5,476 |
| S2 Default       |       9,451 | 1,093,516,949 |    67.12% |     1,942 |
| S2 Better        |       5,404 |   884,711,436 |    73.40% |     2,102 |
| S2 Best          |         456 |   773,678,211 |    76.74% |     2,294 |
| LZ4 Fastest      |       5,489 | 1,066,961,737 |    67.92% |     3,665 |
| LZ4 Best         |         722 |   903,598,068 |    72.83% |     3,269 |
| Snappy           |         777 | 1,316,042,016 |    60.43% |     1,588 |
| Gzip L5          |       2,345 |   767,729,808 |    76.91% |       467 |

![Compression vs Size](img/csv-v1-comp.png)

Source file: https://files.klauspost.com/compress/nyc-taxi-data-10M.csv.zst

</details>

### Log data

<details>
  <summary>Click To See Data + Charts</summary>

Input Size: 2,622,574,440 bytes

| Compressor       | Speed MiB/s |        Size | Reduction | Dec MiB/s |
|------------------|------------:|------------:|----------:|----------:|
| MinLZ 1          |      27,696 | 186,266,387 |    92.90% |     5,862 |
| MinLZ 2          |      19,558 | 172,551,192 |    93.42% |     5,970 |
| MinLZ 3          |       1,739 | 141,128,842 |    94.62% |     6,729 |
| MinLZ Ultra      |          64 | 125,730,119 |    95.21% |     6,213 |
| MinLZ SIMD 1     |      29,967 | 143,743,002 |    94.52% |     8,623 |
| MinLZ SIMD 2     |      13,126 | 134,202,495 |    94.88% |     8,718 |
| MinLZ SIMD 3     |       2,785 | 106,937,805 |    95.92% |     9,817 |
| MinLZ SIMD Ultra |          77 |  91,737,425 |    96.50% |     9,354 |
| S2 Default       |      23,251 | 230,521,260 |    91.21% |     4,645 |
| S2 Better        |      14,023 | 217,884,566 |    91.69% |     4,778 |
| S2 Best          |       1,631 | 185,357,903 |    92.93% |     5,067 |
| LZ4 Fastest      |      11,427 | 216,323,995 |    91.75% |     5,445 |
| LZ4 Best         |       3,169 | 169,447,971 |    93.54% |     5,471 |
| Snappy           |       3,226 | 290,116,961 |    88.94% |     4,407 |
| Gzip L5          |       7,547 | 142,190,883 |    94.58% |     2,160 |

![Compression vs Size](img/logs-v1-comp.png)

Source file: https://files.klauspost.com/compress/apache.log.zst

</details>

### Serialized Data

<details>
  <summary>Click To See Data + Charts</summary>

Input Size: 1,862,623,243 bytes

| Compressor       | Speed MiB/s |        Size | Reduction | Dec MiB/s |
|------------------|------------:|------------:|----------:|----------:|
| MinLZ 1          |      16,324 | 591,974,386 |    68.22% |     3,541 |
| MinLZ 2          |       8,666 | 518,109,345 |    72.18% |     2,790 |
| MinLZ 3          |         329 | 483,073,294 |    74.06% |     2,925 |
| MinLZ Ultra      |          86 | 443,465,680 |    76.19% |     2,877 |
| MinLZ SIMD 1     |      14,504 | 460,844,754 |    75.26% |     5,574 |
| MinLZ SIMD 2     |       4,507 | 418,840,099 |    77.51% |     5,253 |
| MinLZ SIMD 3     |         509 | 378,029,682 |    79.70% |     5,072 |
| MinLZ SIMD Ultra |          68 | 350,200,658 |    81.20% |     4,499 |
| S2 Default       |      14,418 | 623,832,101 |    66.51% |     3,068 |
| S2 Better        |       5,055 | 568,441,654 |    69.48% |     2,648 |
| S2 Best          |         322 | 553,965,705 |    70.26% |     2,666 |
| LZ4 Fastest      |       7,545 | 618,174,538 |    66.81% |     4,214 |
| LZ4 Best         |         582 | 552,015,243 |    70.36% |     3,695 |
| Snappy           |       1,422 | 589,837,541 |    68.33% |     2,928 |
| Gzip L5          |       2,871 | 434,976,919 |    76.65% |       609 |

![Compression vs Size](img/msgp-v1-comp.png)

Source file: https://files.klauspost.com/compress/github-ranks-backup.bin.zst

</details>

### Backup (Mixed) Data

<details>
  <summary>Click To See Data + Charts</summary>

Input Size: 10,065,157,632 bytes

| Compressor       | Speed MiB/s |          Size | Reduction | Dec MiB/s |
|------------------|------------:|--------------:|----------:|----------:|
| MinLZ 1          |      10,363 | 5,665,919,270 |    43.71% |     2,471 |
| MinLZ 2          |       6,756 | 5,211,238,237 |    48.22% |     2,351 |
| MinLZ 3          |         343 | 4,891,048,094 |    51.41% |     2,601 |
| MinLZ Ultra      |          60 | 4,656,701,972 |    53.73% |     2,307 |
| MinLZ SIMD 1     |       7,716 | 4,997,154,445 |    50.35% |     4,731 |
| MinLZ SIMD 2     |       4,469 | 4,668,561,048 |    53.62% |     4,927 |
| MinLZ SIMD 3     |         395 | 4,426,577,291 |    56.02% |     4,913 |
| MinLZ SIMD Ultra |          50 | 4,265,779,073 |    57.62% |     4,027 |
| S2 Default       |       9,029 | 5,915,541,066 |    41.23% |     2,259 |
| S2 Better        |       5,380 | 5,455,008,813 |    45.80% |     2,165 |
| S2 Best          |         317 | 5,192,490,222 |    48.41% |     2,231 |
| LZ4 Fastest      |       5,960 | 5,850,848,099 |    41.87% |     3,555 |
| LZ4 Best         |         281 | 5,348,131,209 |    46.86% |     3,428 |
| Snappy           |       1,027 | 6,056,946,612 |    39.82% |     2,084 |
| Gzip L5          |       2,261 | 4,917,967,527 |    51.14% |       520 |

![Compression vs Size](img/10gb-v1-comp.png)

Source file: https://mattmahoney.net/dc/10gb.html

</details>

Our conclusion is that the new compression algorithm provides a good compression increase,
while retaining the ability to saturate pretty much any IO either with compression or
decompression given a moderate number of CPU cores.


## Why are concurrent block and stream speeds so different?

In most cases, MinLZ will be limited by memory bandwidth.

Since streams consist of mostly "unseen" data, it will often mean that memory
reads are outside any CPU cache.

Contrast that to blocks, where data has often just been read/produced and therefore
already is in one of the CPU caches.
Therefore, block (de)compression will more often take place with data read from cache
rather than a stream, where data can be coming from memory.

Even if data is streamed into cache, the "penalty" will still have to paid at some
place in the chain. So streams will mostly appear slower in benchmarks.

## TurboBench

[TurboBench](https://github.com/powturbo/TurboBench) now includes MinLZ,
and MinLZ is part of its daily benchmark runs.
See the [Linux x86-64 ranking](https://github.com/powturbo/TurboBench/blob/master/turbobench_/bench_linux-x86-64/benchmark_Rank.md)
for the latest results.

These runs use the Silesia corpus, a small and rather dated set of files
that is not the most representative of real-world data.
We encourage you to run your own benchmarks with your own data.

MinLZ benchmarks are independent 8MB blocks, both compressed and decompressed
single threaded. Most of the compared compressors are single block compressed.

RISCV users should use the classic MinLZ blocks since RISCV currently uses scalar fallback.

# Commandline utility

Official releases can be downloaded from the [releases](https://github.com/minio/minlz/releases) section
with binaries for most platforms.

To install from source execute `go install github.com/minio/minlz/cmd/mz@latest`.

## Usage

```
λ mz
MinLZ compression tool vx.x built at home, (c) 2025 MinIO Inc.
Homepage: https://github.com/minio/minlz

Usage:
Compress:     mz c [options] <input>
Decompress:   mz d [options] <input>
 (cat)    :   mz cat [options] <input>
 (tail)   :   mz tail [options] <input>

Without options 'c' and 'd' can be omitted. Extension decides if decompressing.

Compress file:    mz file.txt
Compress stdin:   mz -
Decompress file:  mz file.txt.mz
Decompress stdin: mz d -
```

Note that all option sizes KB, MB, etc. are base 1024 in the commandline tool.

Speed indications are base 10.

### Compressing

<details>
  <summary>Click To Compression Help</summary>

```
Usage: mz c [options] <input>

Compresses all files supplied as input separately.
Output files are written as 'filename.ext.mz.
By default output files will be overwritten.
Use - as the only file name to read from stdin and write to stdout.

Wildcards are accepted: testdir/*.txt will compress all files in testdir ending with .txt
Directories can be wildcards as well. testdir/*/*.txt will match testdir/subdir/b.txt

File names beginning with 'http://' and 'https://' will be downloaded and compressed.
Only http response code 200 is accepted.

Options:
  -0    Perform no compression
  -1    Compress faster, but with a minor compression loss
  -2    Default compression speed (default true)
  -3    Compress more, but a lot slower
  -bench int
        Run benchmark n times. With -dict, also without the dictionary, to compare. No output will be written
  -block
        Use as a single block. Will load content into memory. Max 8MB.
  -bs string
        Max block size. Examples: 64K, 256K, 1M, 8M. Must be power of two and <= 8MB (default "8M")
  -c    Write all output to stdout. Multiple input files will be concatenated
  -classic
        Write classic MinLZ blocks, which all MinLZ decoders can read. Without it, SIMD blocks are written, which need a decoder for MinLZ format specification v1.1. With -dict, both need v1.2
  -cpu int
        Maximum number of threads to use (default 32)
  -enc.opts string
        Options of SIMD blocks that trade size for decode speed, comma-separated: noov=0-3, split=0-2, maxlen=0-3, ent=0-6, opcost=0-4, near, shape, backref=0-3, minmatch=0-5, nodelta, bigchunks, smallchunks, lits. A key alone is step 1. Of bigchunks and smallchunks, the last applies. Levels an option doesn't apply to ignore it. 'mz tune' finds those that suit an input
  -help
        Display help
  -index
        Add seek index (default true)
  -o string
        Write output to another file. Single input file only
  -pad string
        Pad size to a multiple of this value, Examples: 500, 64K, 256K, 1M, 4M, etc (default "1")
  -q    Don't write any output to terminal, except errors
  -recomp
        Recompress MinLZ, Snappy or S2 input
  -rm
        Delete source file(s) after success
  -safe
        Do not overwrite output files
  -simd.delta
        Store SIMD literals as deltas, mainly for binary data. Not with -classic, -0, -3 or -ultra, which decide themselves
  -ultra
        Compress the most, about 20 times slower than -3, up to 75 times on very compressible data. Needs about 180MB of memory per -cpu thread with 8MB blocks, 125MB with -classic
  -verify
        Verify files, but do not write output
  -xfast
        Compress fastest, with a major compression loss

Example:

λ mz c apache.log
Compressing apache.log -> apache.log.mz 2622574440 -> 170960982 [6.52%]; 4155.2MB/s
```
</details>

## Decompressing

<details>
  <summary>Click To Decompression Help</summary>

```
Usage: mz d [options] <input>

Decompresses all files supplied as input. Input files must end with '.mz', '.s2' or '.sz'.
Output file names have the extension removed. By default output files will be overwritten.
Use - as the only file name to read from stdin and write to stdout.

Wildcards are accepted: testdir/*.txt will decompress all files in testdir ending with .txt
Directories can be wildcards as well. testdir/*/*.txt will match testdir/subdir/b.txt

File names beginning with 'http://' and 'https://' will be downloaded and decompressed.
Extensions on downloaded files are ignored. Only http response code 200 is accepted.

Options:
  -bench int
        Run benchmark n times. No output will be written
  -block
        Decompress single block. Will load content into memory. Max 8MB.
  -block-debug
        Print block encoding
  -c    Write all output to stdout. Multiple input files will be concatenated
  -cpu int
        Maximum number of threads to use (default 32)
  -follow
        Follow file like tail -f, reopening when EOF is reached
  -help
        Display help
  -limit string
        Return at most this much data. Examples: 92, 64K, 256K, 1M, 4M
  -o string
        Write output to another file. Single input file only
  -offset string
        Start at offset. Examples: 92, 64K, 256K, 1M, 4M. Requires Index
  -q    Don't write any output to terminal, except errors
  -rm
        Delete source file(s) after success
  -safe
        Do not overwrite output files
  -tail string
        Return last of compressed file. Examples: 92, 64K, 256K, 1M, 4M. Requires Index
  -verify
        Verify files, but do not write output

Example:

λ mz d apache.log.mz
Decompressing apache.log.mz -> apache.log 170960982 -> 2622574440 [1534.02%]; 2660.2MB/s
```
</details>

Tail, Offset and Limit can be made to forward to the next newline by adding `+nl`.

For example `mz d -c -offset=50MB+nl -limit=1KB+nl enwik9.mz` will skip 50MB, 
search for the next newline, start outputting data. 
After 1KB, it will stop at the next newline.

Partial files - decoded with tail, offset or limit will have `.part` extension.

## Searching

The `search` (or `find` or `s`) command searches for a literal pattern in compressed streams,
using search tables to skip non-matching blocks:

```
mz search [options] <pattern> <file...>
```

Options:
- `-l` Print matching lines (default: show match offsets)
- `-c` Print match count only
- `-n` Include line numbers (with `-l`)
- `-q` Quiet mode, exit code only (0=found, 1=not found, 2=error)
- `-bail` Error if search tables are not available

Example:

```
$ mz search -l "error_pattern" server.log.mz
10506612227:{"message":"error_pattern found in processing"}
```

Files must be compressed with `-search` to include search tables:

```
$ mz c -search=6 server.log
$ mz c -search=4 -search.prefixes="," data.csv
```

Without search tables, the search command falls back to decompressing every block.

## Dictionaries

`mz dict build` builds dictionaries from sample files, one for each level of `-level`:

```
λ mz dict build -level 1,2 samples/*.json
```

With one input file, it builds them for a stream of that file, with blocks of `-bs`:

```
λ mz dict build -level 2 -bs 1M server.log
```

Dictionaries are written as `<id>.mzd`, where `<id>` is the ID of the dictionary,
such as `3680-7aae-2472-a609.mzd`.

`mz c -dict <file>` compresses with a dictionary, which streams include.
With `-dict.id`, streams only name it, and decompressing them needs the dictionary file:
mz looks for `<id>.mzd` next to the input, in the current directory, in `-dict.dir`
and in the directories of `MZ_DICT_PATH`, or takes it from `mz d -dict <file>`.
Blocks (`mz c -block`) always need `-dict` to decompress.

Other commands:
- `mz dict convert` converts a zstd, S2 or raw dictionary to a MinLZ dictionary.
- `mz dict info` shows what dictionaries hold. `-show` prints their parts, and `-save` writes them to files.
- `mz dict comment` shows or changes the comment of a dictionary: text about it, which `mz dict build` and `convert` fill with how they made it.
- `mz dict extract` writes the dictionaries that compressed streams include to files.
- `mz stats` shows what the blocks of streams take from their dictionaries.

# Snappy/S2 Compatibility

MinLZ is designed to be easily upgradable from [Snappy](https://github.com/google/snappy) 
and [S2](https://github.com/klauspost/compress/tree/master/s2#s2-compression).

Both the streaming and block interfaces in the Go port provide seamless
compatibility with existing Snappy and S2 content.
This means that any content encoded with either will be decoded correctly by MinLZ.

Content encoded with MinLZ cannot be decoded by Snappy or S2.  

| Version        | Snappy Decoder | S2 Decoder | MinLZ Decoder |
|----------------|----------------|------------|---------------|
| Snappy Encoder | ✔              | ✔          | ✔ (*)         |
| S2 Encoder     | x              | ✔          | ✔ (*)         |
| MinLZ Encoder  | x              | x          | ✔ (**)        |

(*) MinLZ decoders *may* implement fallback to S2/Snappy. 
This is however not required and ports may not support this.

(**) Decoders for format v1.0, such as this package before v1.3.0, cannot read SIMD blocks, nor streams written with SIMD levels (the `mz c` default).

# License

MinLZ is Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

Based on code from [snappy-go](https://github.com/golang/snappy) project.

# Ports

Reference code is provided in the `internal/reference` folder.
This provides simplified, but explicit versions of the block de/encoder;
stream and index decoders with minimal dependencies.

There are official Go and Rust ports; see the table below. 
If you are interested in porting MinLZ to another language, open a discussion topic.

If you do a port, feel free to send in a PR for this table:

| Feature         | [Go][port-go] | [Rust (KarpelesLab)][port-rs-kl] | [Rust (MinIO)][port-rs-minio] |
|-----------------|---------------|----------------------------------|-------------------------------|
| License         | Apache 2.0    | BSD-3-Clause                     | Apache 2.0                    |
| Block Read      | ✅            | ✅                               | ✅                            |
| Block Write     | ✅            | ✅                               | ✅                            |
| SIMD Blocks     | ✅            |                                  | ✅                            |
| Stream Read     | ✅            | ✅                               | ✅                            |
| Stream Write    | ✅            | ✅                               | ✅                            |
| Index           | ✅            | ✅                               | ✅                            |
| Search          | ✅            |                                  |                               |
| Snappy Fallback | ✅            | ✅                               |                               |
| Dictionaries    | ✅            |                                  |                               |

[port-go]: https://github.com/minio/minlz
[port-rs-kl]: https://github.com/KarpelesLab/minlz-rs
[port-rs-minio]: https://github.com/minio/minlz-rs


Indicated features must support all parts of each feature as described in the specification.
However, it is up to the implementation to decide the encoding implementation(s).  
