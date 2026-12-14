# Dictionaries

A dictionary makes small pieces of data compress much better. You build it once from examples of your data, and then use it both to compress and to decompress.

This guide explains what dictionaries do, when they help, how to build good ones, and how to use them, with the `mz` command line tool and from Go.

## What a dictionary does

A compressor saves space by finding text it has seen before, and writing "copy these bytes from back there" instead of the bytes themselves. That works well on a large file, which is full of repeats. A small piece of data, such as a single JSON record or a few log lines, has almost nothing before it to copy from, so it compresses poorly.

A dictionary gives the compressor something to copy from before the data even starts. It holds text that is typical of your data. Both sides have the same dictionary, so the compressed data can point into it:

```
Without a dictionary:

  {"id":4711,"name":"Ann","email":"ann@example.com","created":"2026-12-03T10:00:00Z"}
   └─ nothing earlier to copy from, so most of the record is stored as it is


With a dictionary that has seen many records like it:

  dictionary:  ... {"id": ... ,"name":" ... ","email":" ... @example.com","created":"2026-12-0 ...
                        ▲              ▲           ▲              ▲                 ▲
  record:      {"id":4711,"name":"Ann","email":"ann@example.com","created":"2026-12-03T10:00:00Z"}
                └── most of the record becomes short "copy from the dictionary" instructions
```

A MinLZ dictionary holds up to three parts, which the builder makes for you:

* **Content:** up to 128 KiB of example text that compressed data copies from, as if it came just before it.
* **Phrase book:** up to 65535 short strings that your data uses often, which compressed data refers to by number. A number is shorter than a "copy from back there" instruction.
* **Tables:** for the SIMD levels, ready-made coding tables, so blocks don't need to carry tables of their own. This also makes decompression a little faster.

The dictionary is not changed by using it, so one dictionary can be shared by any number of files and programs at the same time.

## When dictionaries help

Dictionaries help when you compress **many small, similar pieces of data**. The data must be uniform: the pieces should share structure, field names, formats and words.

Some examples from our measurements, compared with compressing the same data without a dictionary:

| Data | Typical gain |
|---|---|
| JSON records of about 1 KB each, compressed one at a time | 75-80% smaller |
| Go source files, compressed one file at a time | about 44% smaller |
| Log files and JSON event streams, in blocks of 64 KB | 15-38% smaller |
| The same streams, in blocks of 1 MB | 3-22% smaller |
| A backup of a whole disk (`tar` of mixed files) | nothing |

Good candidates:

* records stored or sent one by one: JSON, CSV rows, database rows, protobuf or msgpack messages of one schema;
* API requests and responses;
* log lines, and log files compressed in small blocks;
* many small files of the same kind: source code, configuration, HTML pages of one site;
* streams of uniform data, such as logs and event streams: a dictionary built for the stream can be included in it (see [Including the dictionary or not](#including-the-dictionary-or-not)), and the stream with its dictionary is often smaller than the stream without one.

Poor candidates:

* **Mixed data**, such as backups, disk images or archives of many kinds of files. There is no "typical" text for a dictionary to hold.
* **Data that is already compressed**, such as images, video, audio or ZIP files.
* **Random or encrypted data.**
* **Large files** compressed in large blocks. The dictionary still helps, but much less, because each block already has plenty to copy from.

A rule of thumb: the smaller the pieces you compress, and the more alike they are, the more a dictionary gains. If you can't say what a "typical" piece of your data looks like, a dictionary won't help.

### What it costs

* **Decompression** is about as fast as without a dictionary: within about 1.5 times either way.
* **Compression** takes more time, how much depends on the level and the data. The faster levels typically need 1-1.6 times their usual time, and the slowest levels up to about twice. `-ultra` on very small records can take 3-4 times as long.
* **Memory:** a dictionary file is usually 50-300 KB. When you compress with it, MinLZ builds lookup tables for it once per level. They take from a few hundred KB at the fast levels to about 10 MB at the slowest ones.
* **Bookkeeping:** you must keep the dictionary for as long as you keep data compressed with it, unless the data includes it (see [Including the dictionary or not](#including-the-dictionary-or-not)).

## Quick start

Build a dictionary from sample files, compress with it, and decompress:

```
λ mz dict build samples/*.json
...
-> 3680-7aae-2472-a609.mzd

λ mz c -dict 3680-7aae-2472-a609.mzd record.json
λ mz d record.json.mz
```

The dictionary is written to a file named after its ID, here `3680-7aae-2472-a609.mzd`. By default compressed files include the dictionary, so `mz d` needs nothing else.

## Building good dictionaries

### Choose good samples

The dictionary learns from samples, so the samples decide how good it is.

* **Use real data, like the data you will compress.** If you will compress user records, sample user records, not log files.
* **Use enough samples.** Hundreds to thousands of samples is a good start. More samples give a more reliable dictionary, up to the memory the builder may use.
* **Cover the variety.** If you have several kinds of records, include all kinds, roughly in the proportions you expect.
* **Use recent data.** If your data changes over time, build from recent samples, and rebuild now and then.
* **Mind what the samples hold.** A dictionary holds bytes of its samples as they are, and a stream that includes it carries them. Don't build from data that readers of your compressed data mustn't see, or keep the dictionary, and the streams that include it, as private as the samples.

Don't build one dictionary for very different kinds of data. Build one per kind instead: one for user records, one for orders, and so on.

### Many files, or one large file

`mz dict build` works in two ways, depending on what you give it.

**Several files:** each file is a sample, and files over 8 MB are cut into pieces of 8 MB. A directory stands for all files below it, and `**` matches any number of directories, as in `logs/**/*.json`. Use this for records and small files that you compress one by one. If your samples are in large files, cut them into pieces with `-bs`. One file is always built for a stream, as below, so split a single file of samples into several files first:

```
λ mz dict build -level 2 records/*.json        each file is a sample
λ mz dict build -level 2 -bs 4K exports/*.ndjson   pieces of 4 KB are samples
```

**One file:** the dictionary is built for compressing that file, or files like it, as a stream with blocks of `-bs` (8 MB by default, as `mz c`), which must be at least 4 KB and larger than `-size`. Use the same `-bs` when you compress:

```
λ mz dict build -level 2 -bs 1M server.log
λ mz c -2 -bs 1M -dict <id>.mzd server-2026-12-04.log
```

### A dictionary for one file only

If the dictionary will only ever compress the input it is built from, such as one large file that you compress once, `-whole` fits it to that input:

```
λ mz dict build -whole -level 2 -bs 1M dump.sql
λ mz c -2 -bs 1M -dict <id>.mzd dump.sql
```

Normally the builder keeps test samples apart, so that the dictionary also suits other data like the samples (see [Read the report](#read-the-report)). With `-whole`, it keeps none apart: all samples build the dictionary, and every choice is tested on the whole input, every block of the file as `mz c` compresses it. The choices also count the bytes of the dictionary itself, as the compressed file includes it, so the dictionary can get fewer phrases than without `-whole`. This gives the smallest compressed file, but the builder compresses the whole input about 100 times at each level, so on a large file a build takes far longer.

The report then describes the whole input: the `input` line shows how much smaller the blocks of the file get, and the `in stream` line adds the dictionary to those blocks, which is the size that the build makes smallest, against the same blocks compressed without a dictionary. The file that `mz c` writes takes a few bytes more for each block.

With several input files, `-whole` fits the dictionary to the samples themselves in the same way. It tests on all of them, which it holds in memory, and builds from the samples within `-train`.

### Build for the level you use

Each compression level works a little differently, so a dictionary is built for one level. It works with every level, but compresses best with the level it was built for. Use the same level options for `mz dict build` as for `mz c`: `-level` takes `xfast`, `1`, `2`, `3` or `ultra`, like the `mz c` options `-xfast`, `-1`, `-2`, `-3` and `-ultra`. Add `-classic` if you compress with `-classic`.

If you're not sure which level you'll use, or want one dictionary for several, build with `-level 3`: it gives the best dictionary overall, and it works well at the other levels. For the faster levels, `-level 2` is a good choice. `ultra` is usually overkill.

You can build for several levels at once. Each level gets the dictionary that suits it best, and levels that get the same dictionary share the file:

```
λ mz dict build -level 1,2,3 samples/*.json
```

### Read the report

The builder keeps a quarter of the samples apart as test samples, and doesn't use them to build the dictionary. It picks them at random, but the same each time, so the same samples in the same order build the same dictionary. It compresses them with the new dictionary, so the report estimates what to expect on data the dictionary hasn't seen. It is an estimate, as the builder also uses them to choose between options, such as how many phrases to keep. For a final number, compress data that wasn't among the samples with `mz c -bench 1 -dict <id>.mzd <file>`:

```
Samples:     8464, 16771750 bytes. Test samples: 2116, 4272649 bytes, not used for building
Level 3:     dictionary 0631-b387-c66d-d1f4, 230797 bytes
  content:   65536 bytes, stored in 24394 bytes
  test:      compressed to 1752246 bytes without the dictionary, 982562 bytes with it (-43.9%)
  phrases:   47929 phrases take 205818 bytes, and save 16.5% against 1223027 bytes with the content alone
  tables:    12 tables take 576 bytes, and save 3.8% against 1021579 bytes without them
-> 0631-b387-c66d-d1f4.mzd
```

* **test** is the line that matters: how much smaller the test samples got. If the gain is small, the data may not suit dictionaries, or the samples may not be like the data.
* **phrases** and **tables** show what those parts add, and how much room they take in the dictionary. Phrases make the faster levels slower, so their dictionaries leave the phrases out unless they save enough on the test samples: 3% at `xfast`, 0.8% at level 1 (1.5% with `-classic`) and 0.3% at level 2. The report then says `none`. This holds with `-phrases.size` and `-phrases.min` too.
* For a single file, **in stream** shows how many bytes the dictionary adds to a compressed file that includes it.

### Size and options

The defaults suit most uses. These options change them:

* **`-size`** sets the size of the content, 64 KB by default and at most 128 KB. Larger content can help with varied data, but a larger dictionary doesn't always compress better.
* **`-phrases`, `-phrases.size` and `-phrases.min`** make the phrase book smaller:
  * `-phrases` caps the number of phrases;
  * `-phrases.size` keeps the most useful phrases that fit in a number of bytes;
  * `-phrases.min` leaves out phrases that are rarely used.

  This matters when the dictionary is included in every compressed file. If you keep the dictionary separately, the full phrase book costs nothing extra.
* **`-tables`** sets how many tables to build for each kind of data, at most 4 (the default); 0 builds none. Tables help the SIMD levels most with small blocks.
* **`-effort`** trades build time and memory for a better dictionary:
  * 1 builds from the samples alone, and is fastest;
  * 2 and 3 also compress all the input once at each level, and improve the dictionary with what they learn;
  * 3, the default, gives the best dictionaries.

  As a rough guide, a build for one level needs about 1-2 GB of memory on a few cores. Higher efforts, more levels and more cores need more: each core that works at the slowest levels adds a few hundred MB, so a build on a large machine can need several GB. `-cpu` limits that.
* **`-train`** sets how much of the samples the builder holds in memory: 256 MB by default for one file, 16 MB for several.

### Keep dictionaries up to date

If your data changes over time (new fields, new message types, new log formats), the dictionary slowly becomes less useful. Rebuild it from recent samples now and then, and compare the test lines of the old and the new dictionary.

A rebuilt dictionary gets a new ID. Keep the old dictionary for as long as you keep data compressed with it, unless that data includes its dictionary.

## Using dictionaries with mz

### Compress and decompress

```
λ mz c -dict 3680-7aae-2472-a609.mzd data.json            includes the dictionary
λ mz c -dict 3680-7aae-2472-a609.mzd -dict.id data.json   only names it by ID
λ mz d data.json.mz
```

`mz cat`, `mz tail`, `mz search` and `mz stats` accept the same dictionary options as `mz d`.

### Including the dictionary or not

By default every compressed file **includes** the dictionary. The file is then self-contained and decompresses anywhere, but it is larger by the size of the dictionary, as the "in stream" line of the build report shows. This is the right choice for a few large files.

With **`-dict.id`**, the file only **names** the dictionary by its ID. This saves the size of the dictionary in every file, which matters for many small files, but you need the dictionary file to decompress, even when the file is concatenated after one that includes the dictionary.

### Where mz finds dictionaries

To decompress a file that only names its dictionary, mz looks for `<id>.mzd` in these places, in this order:

1. the files given with `-dict` (comma-separated);
2. the directory of the input file;
3. the current directory;
4. the directory given with `-dict.dir`;
5. the directories listed in the environment variable `MZ_DICT_PATH`.

Keeping dictionaries in one directory and pointing `MZ_DICT_PATH` at it is often the easiest.

Single blocks (`mz c -block`, files ending in `.mzb`) don't record which dictionary they used. Decompress them with `-dict` and the dictionary they were compressed with.

### Inspect, extract and convert

* **`mz dict info <file.mzd>`** shows a dictionary's ID, size, parts and comment.
  * `-show` also prints the content, the phrases and the tables.
  * `-save` writes them to files to look at.
* **`mz dict extract <file.mz>`** writes the dictionaries that compressed files include to `.mzd` files.
* **`mz dict convert <file>`** turns a zstd, S2 or raw dictionary into a MinLZ dictionary. Only the content carries over, so a dictionary built with `mz dict build` usually does better.

`mz stats` shows how much each file takes from its dictionary: how much of the content it copies, and which phrases and tables it uses.

### Comments

A dictionary can hold a comment: up to 16 KB of text about it. `mz dict build` and `mz dict convert` write how they made the dictionary: the mz version, the date, the options, the input and the test results. Add your own text with `-comment`:

```
λ mz dict build -level 2 -comment "Orders API, schema v3" records/*.json
```

* `mz dict comment <file.mzd>` shows the comment, as does `mz dict info`.
* `mz dict comment -set "text"`, `-add "text"` and `-clear` change it in the file.

Changing the comment keeps the ID, so compressed data still finds the dictionary. Streams that include a dictionary leave its comment out, and `mz dict extract` keeps a dictionary file that is already there, with its comment.

## Using dictionaries in Go

### Build a dictionary

`BuildDicts` builds dictionaries from samples. Each sample should be like one piece of data that you will compress, for example one record:

```Go
	// records holds samples of the data, such as one JSON record each.
	builds, err := minlz.BuildDicts(records, []int{minlz.LevelBalanced})
	if err != nil {
		return err
	}
	b := builds[0]
	fmt.Printf("Test samples: %d bytes without the dictionary, %d with it\n", b.Without, b.Size)

	// Save the dictionary.
	err = os.WriteFile("records.mzd", b.Dict.Bytes(), 0o644)
```

`BuildStreamDicts` builds dictionaries for a stream written with `WriterBlockSize(blockSize)`, from a file or anything else you can read at any position:

```Go
	f, err := os.Open("server.log")
	if err != nil {
		return err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return err
	}
	builds, err := minlz.BuildStreamDicts(f, st.Size(), 1<<20, []int{minlz.LevelBalanced})
```

Options such as `DictBuildContentSize`, `DictBuildEffort`, `DictBuildPhraseMaxSize`, `DictBuildMemory`, `DictBuildConcurrency` and `DictBuildWholeInput` (`-whole`) match the `mz dict build` options above.

With one version of MinLZ, the same samples and options always give the same dictionary, on any platform. Other versions can give another dictionary: see [Changes between versions](#changes-between-versions).

### Load a dictionary

```Go
	b, err := os.ReadFile("records.mzd")
	if err != nil {
		return err
	}
	dict, err := minlz.ParseDict(b)
```

A `*Dict` can be used by any number of goroutines at once. Load it once and keep it.

`dict.Comment()` returns the comment, and `dict.WithComment(text)` returns the dictionary with another comment and the same ID.

`NewDict(content, -1)` makes a dictionary of content only, from any bytes, such as the content of a dictionary you already have.

### Compress single blocks

```Go
	compressed, err := dict.Encode(nil, record, minlz.LevelBalanced)
	...
	record, err = dict.Decode(nil, compressed)
```

Decoding needs the same dictionary that encoded the block. Always use the slice that `Decode` returns: it doesn't always start at `dst[0]`.

### Compress streams

```Go
	// Include the dictionary in the stream:
	w := minlz.NewWriter(output, minlz.WriterDict(dict))
```

```Go
	// Or only name it in the stream, and give it to the reader:
	w := minlz.NewWriter(output, minlz.WriterDictID(dict))
	...
	r := minlz.NewReader(input, minlz.ReaderDicts(dict))
```

* **Many dictionaries:** `ReaderDictResolver` lets the reader look up dictionaries by ID, for example from a directory or a database, when there are too many to give up front.
* **Missing dictionary:** a reader without the dictionary that a stream names returns a `DictMissingError` with the ID it needs. It matches `ErrDictMissing` with `errors.Is`.
* **Block size:** with a dictionary, each block of a stream holds the block size minus the content size of the dictionary.

Indexes, seeking and searching work on streams with dictionaries as without.

## Dictionary IDs

Every dictionary has an ID, a 64-bit hash of the dictionary, written like `3680-7aae-2472-a609`. Compressed data refers to its dictionary by this ID, and `mz` names dictionary files after it. The same dictionary always has the same ID, and a rebuilt or changed dictionary gets a new one. The comment is left out of the hash, so changing it keeps the ID.

IDs are not guaranteed to be unique, but two different dictionaries rarely share one: among a million dictionaries, the chance is about one in 37 million. Still, don't put more dictionaries than you need in one place, such as one dictionary directory or one reader. The hash is not cryptographic either: anyone can make a dictionary with a given ID, so an ID doesn't prove where a dictionary came from. Only load dictionaries from sources you trust.

## Changes between versions

Dictionary builds and compressed output only stay the same within one version of MinLZ. New versions change the builder and the encoders, so expect other output from the same input:

* **Building:** the same samples and options can give another dictionary, and so a new ID. Keep the dictionaries you use: don't count on building one again to get the same ID. The comment that `mz dict build` writes names the version of mz that built the dictionary.
* **Compressing:** the same data and dictionary can compress to other bytes. Don't compare compressed data from different versions byte for byte.

Dictionaries you already have keep their IDs, and data compressed with them still decodes with later versions.
