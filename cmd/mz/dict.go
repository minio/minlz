// Copyright 2026 MinIO Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"math/bits"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"

	"github.com/klauspost/compress/s2"
	"github.com/klauspost/compress/zstd"
	"github.com/minio/minlz"
	"github.com/minio/minlz/cmd/internal/filepathx"
	"github.com/minio/minlz/internal/cover"
	"github.com/minio/minlz/internal/dictbuild"
	"github.com/zeebo/xxh3"
)

const (
	// maxDictFile is more than the largest dictionary, about 4.4 MB.
	maxDictFile = 5 << 20
	// maxConvertFile bounds the input of mz dict convert, which keeps at most the last 128 KiB of content.
	maxConvertFile = 64 << 20

	chunkTypeStreamID = 0xff
	chunkTypeDict     = 0x21
	chunkTypeDictID   = 0x22
)

var zstdDictMagic = []byte{0x37, 0xa4, 0x30, 0xec}

// mainDict dispatches `mz dict <subcommand> ...`.
func mainDict(args []string) {
	if len(args) < 1 {
		dictUsage(os.Stderr)
		os.Exit(1)
	}
	switch args[0] {
	case "build":
		mainDictBuild(args[1:])
	case "convert":
		mainDictConvert(args[1:])
	case "info":
		mainDictInfo(args[1:])
	case "extract":
		mainDictExtract(args[1:])
	case "help", "-h", "--help":
		dictUsage(os.Stdout)
		os.Exit(0)
	default:
		fmt.Fprintf(os.Stderr, "unknown dict subcommand: %q\n\n", args[0])
		dictUsage(os.Stderr)
		os.Exit(1)
	}
}

func dictUsage(w io.Writer) {
	fmt.Fprintln(w, `Dictionaries make small inputs compress better. They hold content that compressed
data refers to, as if it had come just before it.

Subcommands:
  build    Build a dictionary from sample files.
  convert  Convert a zstd, S2 or raw dictionary to a MinLZ dictionary.
  info     Show the details of dictionaries.
  extract  Write the dictionaries that compressed streams include to files.

Dictionary files are named <id>`+minlzDictExt+` by default, where <id> is the ID of the dictionary,
such as 3680-7aae-2472-a609. 'mz c -dict file' compresses with a dictionary.
Streams compressed with -dict.id only name their dictionary, so decompressing them
needs it: 'mz d -dict file' gives it, or mz finds <id>`+minlzDictExt+` next to the input,
in the current directory, in -dict.dir or in the directories of MZ_DICT_PATH.`)
	fmt.Fprintf(w, "\nUsage: %v dict <build|convert|info|extract> [options] <input...>\n", os.Args[0])
}

// The samples of a stream are the first dictBlockStart bytes of its blocks: later bytes find more in the block itself,
// so a dictionary helps most at the start, and for the same reason stream samples count strings once per block.
// They gain as much as whole blocks, and more than shorter starts of more blocks within the same -train.
// Gains grow with -train and level off from dictStreamTrain; 1G gains a few % more in 4x the time.
const (
	dictBlockStart  = 1 << 20
	dictStreamTrain = "256M"
)

func mainDictBuild(args []string) {
	var (
		fs = flag.NewFlagSet("dict build", flag.ExitOnError)

		size    = fs.String("size", "64K", "Content size, at most 128K")
		bs      = fs.String("bs", "", "With one input file, the block size of its stream, as with 'mz c': 8M by default. With several, cut them into samples of this size, or each file is one")
		train   = fs.String("train", "", "Use at most this much of the samples, spread evenly over the input. They are held in memory. Default: "+dictStreamTrain+" for one input file, else 16M")
		level   = fs.String("level", "2", "Compression levels to build dictionaries for: xfast, 1, 2, 3 or ultra as the options of 'mz c', comma-separated")
		classic = fs.Bool("classic", false, "Fit the dictionaries to classic MinLZ blocks (mz c -classic) instead of SIMD blocks")
		out     = fs.String("o", "", "Output file, with one level only. Default: <id>"+minlzDictExt+" in the current directory")
		cpu     = fs.Int("cpu", runtime.GOMAXPROCS(0), "Maximum number of threads to use")
		quiet   = fs.Bool("q", false, "Don't write any output to terminal, except errors")
		help    = fs.Bool("help", false, "Display help")

		phrases     = fs.Int("phrases", 65535, "Most phrases in the phrase book, at most 65535. 0 builds none")
		phrasesMin  = fs.String("phrases.min", "", "Leave out the phrases with less than this share of all uses of phrases in the held-out samples, such as 0.1%")
		phrasesSize = fs.String("phrases.size", "", "Keep the phrases most used for their size that fit in this many bytes of the dictionary, such as 256K")
		effort      = fs.Int("effort", 2, "Effort on the phrase book: 1, 2 or 3. More takes longer, uses up to 4M, 16M or 64M of the samples, and may compress better")
	)
	fs.Usage = func() {
		w := fs.Output()
		_, _ = fmt.Fprintln(w, `Builds dictionaries from samples of the data they will compress.

With one input file, the dictionary is built for a stream of that file, as 'mz c -dict'
compresses it with blocks of -bs. Its samples are the first 1 MiB of blocks spread over
the file, where a dictionary helps most, and it is tested on the starts of other blocks.
A larger -train samples more blocks, which gains more on large files, but the build
takes longer and needs about as much memory as -train, plus about 300 MB.
The file needs at least 2 blocks, and 4 or more for a reliable result.

With several input files, each file is a sample, or with -bs, each piece of that size
of the files. Samples should be like the files or blocks that the dictionary will
compress. The dictionary is built from 3/4 of the samples, and tested on the rest.

A dictionary holds up to -size bytes of content, and a phrase book: up to 65535
phrases of up to 64 bytes from the samples, which compressed data copies by number.
Phrase books are built for the levels that use them: 1, 2, 3 and ultra.
Each level gets the phrases that compress the held-out samples best at that level;
levels 1 and 2 leave out phrases that gain little, as each phrase costs them time.
-phrases, -phrases.min and -phrases.size make phrase books smaller, for example to
include dictionaries in streams. Dictionary tables are not built yet.

Each level of -level gets the dictionary that suits it best, written as <id>.mzd,
so levels that get the same dictionary share the file.

Wildcards are accepted: testdir/*.json uses all files in testdir ending with .json

Options:`)
		fs.PrintDefaults()
		fmt.Fprintf(w, "\nUsage: %v dict build [options] <input...>\n", os.Args[0])
	}
	fs.Parse(args)
	if *help || fs.NArg() == 0 {
		fs.Usage()
		if *help {
			os.Exit(0)
		}
		os.Exit(1)
	}
	contentSize, err := toSize(*size)
	exitErr(err)
	if contentSize < 1 || contentSize > minlz.MaxDictContentSize {
		exitErr(fmt.Errorf("-size out of range: must be 1B..%dB", minlz.MaxDictContentSize))
	}
	levels, names, err := dictLevels(*level, *classic)
	exitErr(err)
	if *out != "" && len(levels) > 1 {
		exitErr(errors.New("-o takes one level: with several, the dictionaries are written as <id>" + minlzDictExt))
	}
	pbOpts := dictbuild.Options{Entries: *phrases, Effort: *effort, Workers: *cpu}
	if *phrasesMin != "" {
		pbOpts.MinShare, err = toShare(*phrasesMin)
		exitErr(err)
	}
	maxBook, err := toSize(*phrasesSize)
	exitErr(err)
	switch {
	case *phrases < 0 || *phrases > 65535:
		exitErr(errors.New("-phrases out of range: must be 0..65535"))
	case *effort < 1 || *effort > 3:
		exitErr(errors.New("-effort must be 1, 2 or 3"))
	case maxBook > math.MaxInt32:
		exitErr(errors.New("-phrases.size out of range: must be at most 2G"))
	}
	pbOpts.MaxSize = int(maxBook)

	files := globFiles(fs.Args())
	stream := len(files) == 1
	defTrain := "16M"
	if stream {
		defTrain = dictStreamTrain
	}
	budget, err := toSize(cmp.Or(*train, defTrain))
	exitErr(err)
	if budget < 1 {
		exitErr(errors.New("-train must be at least 1B"))
	}
	var samples [][]byte
	var blocks, block, start int64
	if stream {
		bsz, err := toSize(cmp.Or(*bs, "8M"))
		exitErr(err)
		if bsz <= contentSize || bsz > minlz.MaxBlockSize {
			exitErr(fmt.Errorf("-bs out of range: must be more than the %d bytes of -size, and at most %dB", contentSize, minlz.MaxBlockSize))
		}
		st, err := os.Stat(files[0])
		exitErr(err)
		// Blocks hold the block size minus the content (WriterBlockSize).
		block = bsz - contentSize
		blocks = (st.Size() + block - 1) / block
		switch {
		case blocks < 2:
			exitErr(fmt.Errorf("%s is too small for 2 blocks of %d bytes: use a smaller -bs", files[0], block))
		case blocks < 4 && !*quiet:
			fmt.Fprintf(os.Stderr, "Warning: %s has only %d blocks of %d bytes, so the result is noisy\n", files[0], blocks, block)
		}
		start = min(dictBlockStart, block)
		samples = readSamples(files, holdOut(dictPieces(files, block, start, budget, 0)))
	} else {
		// Blocks hold the content and the block.
		maxSample := minlz.MaxBlockSize - contentSize
		pieceSize, err := toSize(*bs)
		exitErr(err)
		if pieceSize > maxSample {
			exitErr(fmt.Errorf("-bs out of range: must be at most %dB with -size %d", maxSample, contentSize))
		}
		samples = readSamples(files, dictPieces(files, pieceSize, 0, budget, maxSample))
	}
	if len(samples) < 2 {
		exitErr(fmt.Errorf("%d samples, but at least 2 are needed: give more input, or cut it into more samples with -bs", len(samples)))
	}
	contents, _, err := cover.Optimize(samples, int(contentSize), cover.OptimizeParams{PerSample: stream, Levels: len(levels), Workers: *cpu},
		func(content []byte, test [][]byte, l int) int64 {
			d, err := minlz.NewDict(content, -1)
			exitErr(err)
			return encodedSize(d.Encode, test, levels[l])
		})
	exitErr(err)

	// The samples that Optimize scores with.
	test := samples[len(samples)*3/4:]
	if !*quiet {
		if stream {
			fmt.Printf("Stream:      %d blocks of %d bytes\n", blocks, block)
			fmt.Printf("Samples:     the first %d bytes of %d blocks, %d bytes. Held out to test: %d, %d bytes\n", start, len(samples), samplesSize(samples), len(test), samplesSize(test))
		} else {
			fmt.Printf("Samples:     %d, %d bytes. Held out to test: %d, %d bytes\n", len(samples), samplesSize(samples), len(test), samplesSize(test))
		}
	}
	pb, err := dictbuild.New(samples[:len(samples)-len(test)], test, pbOpts)
	exitErr(err)
	// first holds the first level that got each dictionary.
	first := map[uint64]int{}
	for l, lvl := range levels {
		r, err := pb.Build(contents[l], lvl)
		exitErr(err)
		d := r.Dict
		name := cmp.Or(*out, dictFileName(d.ID()))
		f, ok := first[d.ID()]
		if !ok {
			first[d.ID()] = l
			writeDict(d, name, false)
		}
		if *quiet {
			continue
		}
		label := fmt.Sprintf("%-13s", "Level "+names[l]+":")
		if ok {
			fmt.Printf("%sdictionary %s, the same as for level %s -> %s\n", label, dictIDString(d.ID()), names[f], name)
		} else {
			fmt.Printf("%sdictionary %s, %d bytes, with content of %d bytes in %d -> %s\n",
				label, dictIDString(d.ID()), len(d.Bytes()), d.ContentSize(), r.ContentSize, name)
		}
		without, with := r.Without, r.Size
		fmt.Printf("  held out:  compressed to %d bytes without the dictionary, %d bytes with it (%+.1f%%",
			without, with, float64(with-without)*100/float64(without))
		if stream {
			fmt.Printf(", %+d bytes per block", (with-without)/int64(len(test)))
		}
		fmt.Println(")")
		switch {
		case r.Entries > 0:
			fmt.Printf("  phrases:   %d phrases take %d bytes, and save %.1f%% against %d bytes with the content alone\n",
				r.Entries, r.BookSize, float64(r.Content-with)*100/float64(r.Content), r.Content)
		case *phrases > 0:
			fmt.Println("  phrases:   none")
		}
		if stream {
			fmt.Printf("  in stream: the dictionary takes %d bytes in a stream that includes it (mz c -dict)\n", 4+len(d.Bytes()))
		}
	}
}

// toShare returns the percentage s of -phrases.min, such as 0.1%, in millionths.
func toShare(s string) (int, error) {
	v, ok := strings.CutSuffix(strings.TrimSpace(s), "%")
	f, err := strconv.ParseFloat(v, 64)
	if share := math.Round(f * 1e4); ok && err == nil && share >= 1 && share <= 1e6 {
		return int(share), nil
	}
	return 0, fmt.Errorf("-phrases.min %q: must be a percentage from 0.0001%% to 100%%, such as 0.1%%", s)
}

// dictLevels returns the levels of a comma-separated list of 'mz c' level options, without repeats, and their names.
func dictLevels(list string, classic bool) (levels []int, names []string, err error) {
	for name := range strings.SplitSeq(list, ",") {
		name = strings.TrimSpace(name)
		l, err := dictLevel(name, classic)
		if err != nil {
			return nil, nil, err
		}
		if !slices.Contains(levels, l) {
			levels, names = append(levels, l), append(names, name)
		}
	}
	return levels, names, nil
}

// holdOut moves an evenly spread quarter of the samples to the end, where Optimize holds them out to score with.
// They are the samples at the centres of equal spans, which keeps the last, often short, block for training.
func holdOut[T any](samples []T) []T {
	n := len(samples)
	t := n - n*3/4
	held := make([]bool, n)
	for j := range t {
		held[(2*j+1)*n/(2*t)] = true
	}
	var train, test []T
	for i, s := range samples {
		if held[i] {
			test = append(test, s)
		} else {
			train = append(train, s)
		}
	}
	return append(train, test...)
}

// dictLevel returns the level of an 'mz c' level option, of SIMD blocks unless classic.
func dictLevel(name string, classic bool) (int, error) {
	levels := map[string][2]int{
		"xfast": {minlz.LevelSuperFastSIMD, minlz.LevelSuperFast},
		"1":     {minlz.LevelFastestSIMD, minlz.LevelFastest},
		"2":     {minlz.LevelBalancedSIMD, minlz.LevelBalanced},
		"3":     {minlz.LevelSmallestSIMD, minlz.LevelSmallest},
		"ultra": {minlz.LevelUltraSIMD, minlz.LevelUltra},
	}
	l, ok := levels[name]
	if !ok {
		return 0, fmt.Errorf("unknown -level %q: must be xfast, 1, 2, 3 or ultra", name)
	}
	if classic {
		return l[1], nil
	}
	return l[0], nil
}

// samplePiece is the part of a file that is a sample: n bytes from off in file number file.
type samplePiece struct {
	file   int
	off, n int64
}

// dictPieces returns the samples of files: the first n bytes, or all with n = 0, of each piece of step bytes of them,
// or of each file with step = 0. If they hold more than budget bytes, pieces spread evenly over the input are taken.
// Whole files may hold at most maxFile bytes.
func dictPieces(files []string, step, n, budget, maxFile int64) []samplePiece {
	sizes := make([]int64, len(files))
	var total int64
	for i, name := range files {
		st, err := os.Stat(name)
		exitErr(err)
		switch {
		case !st.Mode().IsRegular():
			exitErr(fmt.Errorf("%s is not a regular file", name))
		case step == 0 && st.Size() > maxFile:
			exitErr(fmt.Errorf("%s holds more than %d bytes, the largest sample: cut the files into samples with -bs", name, maxFile))
		}
		sizes[i] = st.Size()
		if s := cmp.Or(step, sizes[i]); s > 0 {
			k := min(cmp.Or(n, s), s)
			total += sizes[i]/s*k + min(k, sizes[i]%s)
		}
	}
	var pieces []samplePiece
	var seen, taken int64
	for i := range files {
		s := cmp.Or(step, sizes[i])
		for off := int64(0); off < sizes[i]; off += s {
			l := min(cmp.Or(n, s), s, sizes[i]-off)
			seen += l
			// Taking a piece only while the bytes taken stay within the budget's share of the bytes seen
			// spreads the pieces evenly. Integers keep the samples, and so the dictionary, the same everywhere.
			hi, lo := bits.Mul64(uint64(seen), uint64(budget))
			if share, _ := bits.Div64(hi, lo, uint64(total)); uint64(taken+l) > share {
				continue
			}
			pieces = append(pieces, samplePiece{i, off, l})
			taken += l
		}
	}
	return pieces
}

// readSamples reads the pieces of files into one buffer, in their order, so that cover.Optimize
// uses the training samples, which come first, without copying them.
func readSamples(files []string, pieces []samplePiece) [][]byte {
	var total int64
	for _, p := range pieces {
		total += p.n
	}
	if total > math.MaxInt {
		exitErr(errors.New("-train is too large for this platform"))
	}
	buf := make([]byte, total)
	samples := make([][]byte, len(pieces))
	var f *os.File
	for i, p := range pieces {
		if i == 0 || p.file != pieces[i-1].file {
			if f != nil {
				f.Close()
			}
			var err error
			f, err = os.Open(files[p.file])
			exitErr(err)
		}
		samples[i], buf = buf[:p.n], buf[p.n:]
		_, err := f.ReadAt(samples[i], p.off)
		exitErr(err)
	}
	if f != nil {
		f.Close()
	}
	return samples
}

func samplesSize(samples [][]byte) (n int64) {
	for _, s := range samples {
		n += int64(len(s))
	}
	return n
}

// encodedSize returns the size of the samples encoded at level by enc.
func encodedSize(enc func(dst, src []byte, level int) ([]byte, error), samples [][]byte, level int) (n int64) {
	var buf []byte
	for _, s := range samples {
		var err error
		buf, err = enc(buf, s, level)
		exitErr(err)
		n += int64(len(buf))
	}
	return n
}

func mainDictConvert(args []string) {
	var (
		fs = flag.NewFlagSet("dict convert", flag.ExitOnError)

		from  = fs.String("from", "auto", "Input format: auto, zstd, s2 or raw")
		out   = fs.String("o", "", "Output file. Default: <id>"+minlzDictExt+" in the current directory")
		quiet = fs.Bool("q", false, "Don't write any output to terminal, except errors")
		help  = fs.Bool("help", false, "Display help")
	)
	fs.Usage = func() {
		w := fs.Output()
		_, _ = fmt.Fprintln(w, `Converts a zstd, S2 or raw dictionary to a MinLZ dictionary.

The dictionary gets the last 128 KiB of the content, and the repeat offset of
zstd and S2 dictionaries if it points into those bytes. Tables are not converted.
-from auto takes MinLZ dictionaries as they are, detects zstd dictionaries,
and takes anything else as raw content. S2 dictionaries can't be detected,
so they need -from s2.

Options:`)
		fs.PrintDefaults()
		fmt.Fprintf(w, "\nUsage: %v dict convert [options] <input>\n", os.Args[0])
	}
	fs.Parse(args)
	if *help || fs.NArg() != 1 {
		fs.Usage()
		if *help {
			os.Exit(0)
		}
		os.Exit(1)
	}
	in := fs.Arg(0)
	b, err := readFileMax(in, maxConvertFile)
	exitErr(err)
	format := *from
	if format == "auto" {
		switch {
		case len(b) >= 8 && xxh3.Hash(b[8:]) == binary.LittleEndian.Uint64(b):
			format = "minlz"
		case bytes.HasPrefix(b, zstdDictMagic):
			format = "zstd"
		default:
			format = "raw"
		}
	}
	// pos is the repeat position in content, or negative for none.
	var d *minlz.Dict
	content, pos, what := b, -1, "raw content"
	switch format {
	case "minlz":
		d, err = minlz.ParseDict(b)
		if err != nil {
			exitErr(fmt.Errorf("%s: %w", in, err))
		}
		what = "a MinLZ dictionary, kept as it is"
	case "zstd":
		zd, err := zstd.InspectDictionary(b)
		if err != nil {
			exitErr(fmt.Errorf("%s: zstd dictionary: %w", in, err))
		}
		// Repeat offsets count back from where the data starts, which is the end of the content.
		content, pos = zd.Content(), len(zd.Content())-zd.Offsets()[0]
		what = fmt.Sprintf("zstd dictionary %d", zd.ID())
	case "s2":
		if s2.NewDict(b) == nil {
			exitErr(fmt.Errorf("%s is not an S2 dictionary", in))
		}
		// The S2 repeat is the position, and the size of the content means none.
		r, n := binary.Uvarint(b)
		content, pos, what = b[n:], int(r), "S2 dictionary"
	case "raw":
	default:
		exitErr(fmt.Errorf("unknown -from %q: must be auto, zstd, s2 or raw", *from))
	}
	if d == nil {
		cut := max(len(content)-minlz.MaxDictContentSize, 0)
		if cut > 0 {
			what += fmt.Sprintf(", content cut to the last %d of %d bytes", minlz.MaxDictContentSize, len(content))
		}
		content, pos = content[cut:], pos-cut
		// A position at the last byte gives the repeat offset that blocks start with anyway.
		if pos >= len(content)-1 {
			pos = -1
		}
		d, err = minlz.NewDict(content, max(pos, -1))
		exitErr(err)
	}
	name := cmp.Or(*out, dictFileName(d.ID()))
	if samePath(in, name) {
		exitErr(fmt.Errorf("output %q would overwrite the input", name))
	}
	writeDict(d, name, false)
	if !*quiet {
		fmt.Printf("%s: %s\n", in, what)
		fmt.Printf("Dictionary:  %s, content %d bytes, repeat position %s -> %s\n",
			dictIDString(d.ID()), d.ContentSize(), repeatString(d.Info().RepeatPosition), name)
	}
}

func repeatString(pos int) string {
	if pos < 0 {
		return "none"
	}
	return fmt.Sprint(pos)
}

func mainDictInfo(args []string) {
	var (
		fs     = flag.NewFlagSet("dict info", flag.ExitOnError)
		show   = fs.String("show", "", "Also show these parts: content, phrases or tables, comma-separated, or all")
		asHex  = fs.Bool("hex", false, "Show the content as a hex dump")
		nLines = fs.Int("n", 0, "Show at most this many lines of the content and entries of the phrase book. 0 shows all")
		save   = fs.String("save", "", "Write the parts of the dictionaries to files in this directory")
		safe   = fs.Bool("safe", false, "Do not overwrite existing files")
		help   = fs.Bool("help", false, "Display help")
	)
	fs.Usage = func() {
		w := fs.Output()
		_, _ = fmt.Fprintln(w, `Shows the ID, size and parts of dictionaries, and whether they are valid.
The exit code is 2 if any is not.

With -show, it also shows the parts themselves:
  content  The content that compressed data copies from: as text, 64 bytes per
           line, with the bytes that aren't printable escaped, or with -hex as
           a hex dump. ^ marks the repeat position: a repeat at the start of a
           block copies from there.
  phrases  The entries of the phrase book, which compressed data copies by
           number. 'mz dict build' puts the most used first.
  tables   The tables that SIMD blocks can code their streams with: the values
           that get codes of each length in bits.

-save writes the parts to files named by the ID of the dictionary, to look at
or to use elsewhere. Parts that a dictionary doesn't have get no file:
  <id>.txt          What mz dict info shows of it, with its repeat position.
  <id>.content      The content as it is. 'mz dict convert -from raw' makes a
                    dictionary of content alone of it.
  <id>.phrases.txt  The entries of the phrase book in their order, one per line,
                    quoted as in Go, so strconv.Unquote reads them back.
  <id>.tables.txt   The tables, as -show tables shows them.
mz has no command that makes a dictionary of the parts.

Options:`)
		fs.PrintDefaults()
		fmt.Fprintf(w, "\nUsage: %v dict info [options] <file...>\n", os.Args[0])
	}
	fs.Parse(args)
	if *help || fs.NArg() == 0 {
		fs.Usage()
		if *help {
			os.Exit(0)
		}
		os.Exit(1)
	}
	parts, err := parseDictShow(*show)
	exitErr(err)
	parts.hex, parts.lines, parts.save, parts.safe = *asHex, *nLines, *save, *safe
	valid := true
	for _, name := range globFiles(fs.Args()) {
		b, err := readFileMax(name, maxDictFile)
		exitErr(err)
		// The summary, which -save also saves.
		var sum strings.Builder
		fmt.Fprintf(&sum, "%s:\n", name)
		if len(b) >= 8 {
			fmt.Fprintf(&sum, "  ID:           %s\n", dictIDString(binary.LittleEndian.Uint64(b)))
		}
		fmt.Fprintf(&sum, "  Size:         %d bytes\n", len(b))
		d, err := minlz.ParseDict(b)
		if err != nil {
			fmt.Printf("%s  Valid:        no, %v\n", sum.String(), err)
			valid = false
			continue
		}
		i := d.Info()
		tables, phrases := "none", "none"
		if t := i.Tables; t != [5]int{} {
			tables = fmt.Sprintf("%d tokens, %d literal lengths, %d offset symbols, %d escapes, %d literals", t[0], t[1], t[2], t[3], t[4])
		}
		if i.PhraseEntries >= 0 {
			phrases = fmt.Sprintf("%d entries, %d bytes", i.PhraseEntries, i.PhraseBytes)
		}
		fmt.Fprintf(&sum, "  Content:      %d bytes\n", i.ContentSize)
		fmt.Fprintf(&sum, "  Repeat:       %s\n", repeatString(i.RepeatPosition))
		fmt.Fprintf(&sum, "  Tables:       %s\n", tables)
		fmt.Fprintf(&sum, "  Phrase book:  %s\n", phrases)
		fmt.Fprintf(&sum, "  Valid:        yes\n")
		fmt.Print(sum.String())
		if parts.some() {
			exitErr(parts.run(os.Stdout, b, sum.String()))
		}
	}
	if !valid {
		os.Exit(2)
	}
}

func mainDictExtract(args []string) {
	var (
		fs = flag.NewFlagSet("dict extract", flag.ExitOnError)

		dir   = fs.String("o", ".", "Directory to write the dictionaries to")
		safe  = fs.Bool("safe", false, "Do not overwrite existing files")
		quiet = fs.Bool("q", false, "Don't write any output to terminal, except errors")
		help  = fs.Bool("help", false, "Display help")
	)
	fs.Usage = func() {
		w := fs.Output()
		_, _ = fmt.Fprintln(w, `Writes the dictionaries that compressed streams include to files named <id>`+minlzDictExt+`.
Dictionaries that streams only name are listed on stderr.

Options:`)
		fs.PrintDefaults()
		fmt.Fprintf(w, "\nUsage: %v dict extract [options] <input...>\n", os.Args[0])
	}
	fs.Parse(args)
	if *help || fs.NArg() == 0 {
		fs.Usage()
		if *help {
			os.Exit(0)
		}
		os.Exit(1)
	}
	// seen holds the IDs of dictionaries written (true) or only named (false).
	seen := map[uint64]bool{}
	for _, name := range globFiles(fs.Args()) {
		extractDicts(name, *dir, *safe, *quiet, seen)
	}
}

// extractDicts writes the dictionaries that the streams of the file name include to dir,
// and lists the ones they only name, unless seen has them.
func extractDicts(name, dir string, safe, quiet bool, seen map[uint64]bool) {
	rc, size, _ := openFile(name, false)
	defer rc.Close()
	seeker, _ := rc.(io.Seeker)
	if seeker != nil {
		if _, err := seeker.Seek(0, io.SeekCurrent); err != nil {
			seeker = nil
		}
	}
	var hdr [4]byte
	var n int64
	for off := int64(0); ; off += 4 + n {
		_, err := io.ReadFull(rc, hdr[:])
		if err == io.EOF {
			if seeker == nil || off <= size {
				return
			}
			// Seeks past the end don't fail.
			err = io.ErrUnexpectedEOF
		}
		if err != nil {
			exitErr(fmt.Errorf("%s: %w", name, err))
		}
		typ := hdr[0]
		n = int64(hdr[1]) | int64(hdr[2])<<8 | int64(hdr[3])<<16
		switch {
		case off == 0 && (typ != chunkTypeStreamID || n < 6 || n > 16):
			exitErr(fmt.Errorf("%s is not a MinLZ stream", name))
		case typ == chunkTypeDict && n > maxDictFile, typ == chunkTypeDictID && n != 8:
			exitErr(fmt.Errorf("%s: corrupt dictionary chunk at offset %d", name, off))
		}
		var body []byte
		switch {
		case off == 0 || typ == chunkTypeDict || typ == chunkTypeDictID:
			body = make([]byte, n)
			_, err = io.ReadFull(rc, body)
		case seeker != nil:
			_, err = seeker.Seek(n, io.SeekCurrent)
		default:
			_, err = io.CopyN(io.Discard, rc, n)
		}
		if err != nil {
			exitErr(fmt.Errorf("%s: %w", name, err))
		}
		switch {
		case off == 0 && string(body[:5]) != "MinLz":
			exitErr(fmt.Errorf("%s is not a MinLZ stream", name))
		case typ == chunkTypeDict:
			d, err := minlz.ParseDict(body)
			if err != nil {
				exitErr(fmt.Errorf("%s: dictionary at offset %d: %w", name, off, err))
			}
			if seen[d.ID()] {
				continue
			}
			seen[d.ID()] = true
			file := filepath.Join(dir, dictFileName(d.ID()))
			writeDict(d, file, safe)
			if !quiet {
				fmt.Printf("%s: %d bytes from %s at offset %d\n", file, n, name, off)
			}
		case typ == chunkTypeDictID:
			id := binary.LittleEndian.Uint64(body)
			if _, ok := seen[id]; !ok {
				seen[id] = false
				if !quiet {
					fmt.Fprintf(os.Stderr, "%s: dictionary %s at offset %d is only named, not included\n", name, dictIDString(id), off)
				}
			}
		}
	}
}

// globFiles returns the files that the patterns match.
func globFiles(patterns []string) []string {
	var files []string
	for _, pattern := range patterns {
		found, err := filepathx.Glob(pattern)
		exitErr(err)
		if len(found) == 0 {
			exitErr(fmt.Errorf("unable to find file %v", pattern))
		}
		files = append(files, found...)
	}
	return files
}

// dictIDString formats a dictionary ID as the minlz package does.
func dictIDString(id uint64) string {
	return fmt.Sprintf("%04x-%04x-%04x-%04x", id>>48, id>>32&0xffff, id>>16&0xffff, id&0xffff)
}

// dictFileName is the name of the file of the dictionary with ID id, which mz finds it by.
func dictFileName(id uint64) string {
	return dictIDString(id) + minlzDictExt
}

// writeDict writes d to the file name.
func writeDict(d *minlz.Dict, name string, safe bool) {
	f := createOutput(name, 0o644, safe)
	_, err := f.Write(d.Bytes())
	exitErr(err)
	closeOutput(nil, f, false)
	outputs = nil
}

// readFileMax returns the content of the file name, which may hold at most limit bytes.
func readFileMax(name string, limit int64) ([]byte, error) {
	f, err := os.Open(name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err == nil && int64(len(b)) > limit {
		err = fmt.Errorf("%s holds more than %d bytes", name, limit)
	}
	return b, err
}

// loadDict returns the dictionary in the file name.
func loadDict(name string) *minlz.Dict {
	b, err := readFileMax(name, maxDictFile)
	exitErr(err)
	d, err := minlz.ParseDict(b)
	if errors.Is(err, minlz.ErrCorrupt) {
		err = fmt.Errorf("%w; mz dict convert converts zstd, S2 and raw dictionaries", err)
	}
	if err != nil {
		exitErr(fmt.Errorf("dictionary %s: %w", name, err))
	}
	return d
}

// dictResolver returns the resolver of the dictionaries that streams name: it reads <id>.mzd from the directory
// of the input, the current directory, dir and the directories of MZ_DICT_PATH, in this order.
func dictResolver(input *string, dir string) func(id uint64) (*minlz.Dict, error) {
	return func(id uint64) (*minlz.Dict, error) {
		dirs := []string{".", dir}
		if *input != "-" && !isHTTP(*input) {
			dirs = append([]string{filepath.Dir(*input)}, dirs...)
		}
		file := dictFileName(id)
		for _, p := range append(dirs, filepath.SplitList(os.Getenv("MZ_DICT_PATH"))...) {
			if p == "" {
				continue
			}
			p = filepath.Join(p, file)
			b, err := readFileMax(p, maxDictFile)
			switch {
			case errors.Is(err, os.ErrNotExist):
				continue
			case err != nil:
				return nil, err
			}
			d, err := minlz.ParseDict(b)
			switch {
			case err != nil:
				return nil, fmt.Errorf("dictionary %s: %w", p, err)
			case d.ID() != id:
				return nil, fmt.Errorf("dictionary %s has the ID %s", p, dictIDString(d.ID()))
			}
			return d, nil
		}
		return nil, fmt.Errorf("%w: give it with -dict, or as %s next to the input, in the current directory, in -dict.dir or in MZ_DICT_PATH",
			minlz.DictMissingError{ID: id}, file)
	}
}
