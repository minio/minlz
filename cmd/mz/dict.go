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
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/klauspost/compress/s2"
	"github.com/klauspost/compress/zstd"
	"github.com/minio/minlz"
	"github.com/minio/minlz/cmd/internal/filepathx"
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
	case "comment":
		mainDictComment(args[1:])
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
  comment  Show or change the comment of a dictionary.
  extract  Write the dictionaries that compressed streams include to files.

Dictionary files are named <id>`+minlzDictExt+` by default, where <id> is the ID of the dictionary,
such as 3680-7aae-2472-a609. 'mz c -dict file' compresses with a dictionary.
Streams compressed with -dict.id only name their dictionary, so decompressing them
needs it: 'mz d -dict file' gives it, or mz finds <id>`+minlzDictExt+` next to the input,
in the current directory, in -dict.dir or in the directories of MZ_DICT_PATH.`)
	fmt.Fprintf(w, "\nUsage: %v dict <build|convert|info|comment|extract> [options] <input...>\n", os.Args[0])
}

const (
	// dictBlockStart is the size of the samples of minlz.BuildStreamDicts: the first MiB of blocks.
	dictBlockStart  = 1 << 20
	dictStreamTrain = "256M"
)

func mainDictBuild(args []string) {
	var (
		fs = flag.NewFlagSet("dict build", flag.ExitOnError)

		size    = fs.String("size", "64K", "Content size, at most 128K")
		bs      = fs.String("bs", "", "With one input file, the block size of its stream, as with 'mz c': 8M by default. With several, cut them into samples of this size, or each file is one, cut into 8M blocks if larger")
		train   = fs.String("train", "", "Use at most this much of the samples, spread evenly over the input. They are held in memory. Default: "+dictStreamTrain+" for one input file, else 16M")
		level   = fs.String("level", "2", "Compression levels to build dictionaries for: xfast, 1, 2, 3 or ultra as the options of 'mz c', comma-separated")
		classic = fs.Bool("classic", false, "Fit the dictionaries to classic MinLZ blocks (mz c -classic) instead of SIMD blocks")
		out     = fs.String("o", "", "Output file, with one level only. Default: <id>"+minlzDictExt+" in the current directory")
		cpu     = fs.Int("cpu", runtime.GOMAXPROCS(0), "Maximum number of threads to use")
		quiet   = fs.Bool("q", false, "Don't write any output to terminal, except errors")
		help    = fs.Bool("help", false, "Display help")

		phrases     = fs.Int("phrases", 65535, "Most phrases in the phrase book, at most 65535. 0 builds none")
		phrasesMin  = fs.String("phrases.min", "", "Leave out the phrases with less than this share of all uses of phrases in the test samples, such as 0.1%")
		phrasesSize = fs.String("phrases.size", "", "Keep the phrases most used for their size that fit in this many bytes of the dictionary, such as 256K")
		phrasesAny  = fs.Bool("phrases.anylevel", false, "Keep phrase books usable at every level. By default, the phrase books of xfast, 1 and 2 hold only the phrases those levels find; this adds those that level 3 uses, which makes them larger")
		effort      = fs.Int("effort", 3, "Effort: 1 builds from the samples alone. 2 takes phrases from 64M of the samples, 3 from up to 4G, and both then compress the whole input once at each level to improve the dictionaries, which takes longer. A build for one level needs roughly 1-2 GB of memory, more with more levels and -cpu")
		tables      = fs.Int("tables", 4, "Most tables for each kind of data in SIMD blocks, at most 4. 0 builds none")
		whole       = fs.Bool("whole", false, "Fit the dictionary to the input itself, to compress that input alone: build from all samples, and test each choice on the whole input, counting the bytes of the dictionary. This compresses the input about 100 times at each level, and with several files holds all of them in memory")
		comment     = fs.String("comment", "", "Text to add to the comment of the dictionaries")
	)
	fs.Usage = func() {
		w := fs.Output()
		_, _ = fmt.Fprintln(w, `Builds dictionaries from samples of the data they will compress.

With one input file, the dictionary is built for a stream of that file, as 'mz c -dict'
compresses it with blocks of -bs. Its samples are the first 1 MiB of blocks spread over
the file, where a dictionary helps most, and it is tested on the starts of other blocks,
the test samples, which it is not built from.
A larger -train samples more blocks, which gains more on large files, but the build
takes longer and needs more memory. With the default -train and -effort, a build for
one level needs roughly 1-2 GB, more with more levels and more -cpu.
The file needs at least 2 blocks, and 4 or more for a reliable result.

With several input files, each file is a sample, cut into blocks of 8M if larger,
or with -bs, each piece of that size of the files. Samples should be like the files
or blocks that the dictionary will compress. The dictionary is built from 3/4 of the
samples, and tested on the rest, the test samples.

With -whole, the dictionary is fitted to the input itself, to compress that input alone,
such as one large file with a dictionary of its own. No test samples are kept apart:
all samples build the dictionary, and each choice is tested on the whole input, every
block of the file, or every sample, counting the bytes that the dictionary adds to a
stream that includes it. That compresses the whole input about 100 times at each level,
so it takes far longer on large input. With several files, it holds all of them in
memory, and builds from the samples within -train.

By default, phrases come from all samples, and the build then compresses all of the
input but the test samples once at each level with the dictionaries: the whole file,
or with several, all samples within -train. It improves them with what that uses: the
most used phrases get the shortest numbers, and phrases and content used rarely are
left out or replaced, where the test samples compress better. -effort 1 skips that,
for a faster build that needs less memory.

A dictionary holds up to -size bytes of content, and a phrase book: up to 65535
phrases of up to 64 bytes from the samples, which compressed data copies by number.
Phrase books are built for the levels that use them: xfast (not -classic), 1, 2, 3 and ultra.
Each level gets the phrases that compress the test samples best at that level;
levels xfast, 1 and 2 leave out phrases that gain little, as each phrase costs them time.
-phrases, -phrases.min and -phrases.size make phrase books smaller, for example to
include dictionaries in streams.

Dictionaries for SIMD blocks also get tables, which blocks use to compress their
data instead of including tables of their own, so they help small blocks most.
Up to -tables tables are built for each kind of data, and kept where the test
samples use them and don't get larger, which saves decoders building tables.

Each level of -level gets the dictionary that suits it best, written as <id>.mzd,
so levels that get the same dictionary share the file.

Each dictionary gets a comment that says how it was made: the version of mz, the
date, the options, the input, the samples and the test result. -comment adds text
to it. 'mz dict comment' shows and changes comments.

Wildcards are accepted: testdir/*.json uses all files in testdir ending with .json.
A directory stands for all files below it, and ** matches any number of directories:
testdir/**/*.json uses all files below testdir ending with .json.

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
	if contentSize < 64 || contentSize > minlz.MaxDictContentSize {
		exitErr(fmt.Errorf("-size out of range: must be 64B..%dB", minlz.MaxDictContentSize))
	}
	levels, names, err := dictLevels(*level, *classic)
	exitErr(err)
	if *out != "" && len(levels) > 1 {
		exitErr(errors.New("-o takes one level: with several, the dictionaries are written as <id>" + minlzDictExt))
	}
	var share float64
	if *phrasesMin != "" {
		ppm, err := toShare(*phrasesMin)
		exitErr(err)
		share = float64(ppm) / 1e6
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
	case *tables < 0 || *tables > 4:
		exitErr(errors.New("-tables out of range: must be 0..4"))
	}
	checkComment(*comment)

	files := sampleFiles(fs.Args())
	if *out != "" {
		refuseInput(files, *out)
	}
	// The dictionaries hold bytes of the samples: they get no read permission that a sample lacks.
	mode := os.ModePerm
	for _, name := range files {
		st, err := os.Stat(name)
		exitErr(err)
		mode &= st.Mode()
	}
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
	opts := []minlz.DictBuildOption{
		minlz.DictBuildContentSize(intSize(contentSize)),
		minlz.DictBuildPhrases(*phrases),
		minlz.DictBuildPhraseMinShare(share),
		minlz.DictBuildPhraseMaxSize(intSize(maxBook)),
		minlz.DictBuildPhrasesAnyLevel(*phrasesAny),
		minlz.DictBuildTables(*tables),
		minlz.DictBuildEffort(*effort),
		minlz.DictBuildMemory(budget),
		minlz.DictBuildConcurrency(max(*cpu, 1)),
		minlz.DictBuildWholeInput(*whole),
	}
	var builds []minlz.DictBuild
	var blocks, block int64
	input := fmt.Sprintf("Input: %d files: %s", len(files), cutString(strings.Join(fs.Args(), " "), 200))
	if stream {
		bsz, err := toSize(cmp.Or(*bs, "8M"))
		exitErr(err)
		// mz c can't write streams of smaller blocks (WriterBlockSize).
		if bsz < 4<<10 || bsz <= contentSize || bsz > minlz.MaxBlockSize {
			exitErr(fmt.Errorf("-bs out of range: must be at least 4K, more than the %d bytes of -size, and at most %dB", contentSize, minlz.MaxBlockSize))
		}
		f, err := os.Open(files[0])
		exitErr(err)
		st, err := f.Stat()
		exitErr(err)
		if !st.Mode().IsRegular() {
			exitErr(fmt.Errorf("%s is not a regular file", files[0]))
		}
		input = fmt.Sprintf("Input: %s, %d bytes", files[0], st.Size())
		// Blocks hold the block size minus the content (WriterBlockSize).
		block = bsz - contentSize
		blocks = (st.Size() + block - 1) / block
		switch {
		case blocks < 2:
			exitErr(fmt.Errorf("%s is too small for 2 blocks of %d bytes: use a smaller -bs", files[0], block))
		case blocks < 4 && !*quiet && !*whole:
			fmt.Fprintf(os.Stderr, "Warning: %s has only %d blocks of %d bytes, so the result is noisy\n", files[0], blocks, block)
		}
		builds, err = minlz.BuildStreamDicts(f, st.Size(), intSize(bsz), levels, opts...)
		f.Close()
		exitErr(err)
	} else {
		// Blocks hold the content and the block.
		maxSample := minlz.MaxBlockSize - contentSize
		pieceSize, err := toSize(*bs)
		exitErr(err)
		if pieceSize > maxSample {
			exitErr(fmt.Errorf("-bs out of range: must be at most %dB with -size %d", maxSample, contentSize))
		}
		// -whole tests on all of the input, and the build trains on the samples within the budget (DictBuildMemory).
		read := budget
		if *whole {
			read = math.MaxInt64
		}
		samples := readSamples(files, dictPieces(files, pieceSize, read, maxSample))
		if len(samples) < 2 {
			exitErr(fmt.Errorf("%d samples, but at least 2 are needed: give more input, or cut it into more samples with -bs", len(samples)))
		}
		builds, err = minlz.BuildDicts(samples, levels, opts...)
		exitErr(err)
	}

	if !*quiet {
		b := builds[0]
		if stream {
			fmt.Printf("Stream:      %d blocks of %d bytes\n", blocks, block)
		}
		switch {
		case *whole && stream:
			fmt.Printf("Samples:     the first %d bytes of %d blocks, %d bytes, all used for building. Tests: the whole file\n",
				min(dictBlockStart, block), b.TrainSamples, b.TrainBytes)
		case *whole:
			fmt.Printf("Samples:     %d, %d bytes, used for building. Tests: all %d samples, %d bytes\n",
				b.TrainSamples, b.TrainBytes, b.TestSamples, b.TestBytes)
		case stream:
			fmt.Printf("Samples:     the first %d bytes of %d blocks, %d bytes. Test samples: %d, %d bytes, not used for building\n",
				min(dictBlockStart, block), b.TrainSamples+b.TestSamples, b.TrainBytes+b.TestBytes, b.TestSamples, b.TestBytes)
		default:
			fmt.Printf("Samples:     %d, %d bytes. Test samples: %d, %d bytes, not used for building\n",
				b.TrainSamples+b.TestSamples, b.TrainBytes+b.TestBytes, b.TestSamples, b.TestBytes)
		}
	}
	// levelsOf holds the levels that got each dictionary, and first the first of them.
	levelsOf, first := map[uint64][]int{}, map[uint64]int{}
	for l, r := range builds {
		levelsOf[r.Dict.ID()] = append(levelsOf[r.Dict.ID()], l)
	}
	b := builds[0]
	samples := fmt.Sprintf("Samples: %d (%d bytes), %d of them test samples, not used for building",
		b.TrainSamples+b.TestSamples, b.TrainBytes+b.TestBytes, b.TestSamples)
	tested := "the test samples compress"
	switch {
	case *whole && stream:
		samples = fmt.Sprintf("Samples: %d (%d bytes), all used for building; tested on the whole file", b.TrainSamples, b.TrainBytes)
		tested = "the file compresses"
	case *whole:
		samples = fmt.Sprintf("Samples: %d (%d bytes), used for building; tested on all %d samples (%d bytes)",
			b.TrainSamples, b.TrainBytes, b.TestSamples, b.TestBytes)
		tested = "the samples compress"
	}
	for _, r := range builds {
		refuseInput(files, cmp.Or(*out, dictFileName(r.Dict.ID())))
	}
	for l, r := range builds {
		d := r.Dict
		name := cmp.Or(*out, dictFileName(d.ID()))
		f, ok := first[d.ID()]
		size := 0
		if !ok {
			first[d.ID()] = l
			var levels, tests []string
			for _, k := range levelsOf[d.ID()] {
				levels = append(levels, names[k])
				tests = append(tests, fmt.Sprintf("Level %s: %s to %d bytes, %+.1f%% against %d without the dictionary",
					names[k], tested, builds[k].Size, float64(builds[k].Size-builds[k].Without)*100/float64(builds[k].Without), builds[k].Without))
			}
			cmd := strings.TrimSpace("mz dict build -level=" + strings.Join(levels, ",") + " " + dictFlags(fs))
			cd := withComment(d, slices.Concat([]string{cmd, input, samples}, tests), *comment)
			writeDict(cd, name, false, mode)
			size = len(cd.Bytes())
		}
		if *quiet {
			continue
		}
		label := fmt.Sprintf("%-13s", "Level "+names[l]+":")
		if ok {
			fmt.Printf("%sdictionary %s, the same as for level %s\n", label, dictIDString(d.ID()), names[f])
		} else {
			fmt.Printf("%sdictionary %s, %d bytes\n", label, dictIDString(d.ID()), size)
			fmt.Printf("  content:   %d bytes, stored in %d bytes\n", d.ContentSize(), r.StoredContent)
		}
		test := "  test:     "
		if *whole {
			test = "  input:    "
		}
		fmt.Printf("%s compressed to %d bytes without the dictionary, %d bytes with it (%+.1f%%",
			test, r.Without, r.Size, float64(r.Size-r.Without)*100/float64(r.Without))
		if stream {
			fmt.Printf(", %+d bytes per block", (r.Size-r.Without)/int64(r.TestSamples))
		}
		fmt.Println(")")
		info := d.Info()
		switch {
		case info.PhraseEntries > 0:
			fmt.Printf("  phrases:   %d phrases take %d bytes, and save %.1f%% against %d bytes with the content alone\n",
				info.PhraseEntries, r.StoredPhrases, float64(r.Content-r.Phrases)*100/float64(r.Content), r.Content)
		case *phrases > 0:
			fmt.Println("  phrases:   none, as they saved too little at this level")
		}
		n, what := 0, "tables take"
		for _, k := range info.Tables {
			n += k
		}
		if n == 1 {
			what = "table takes"
		}
		switch {
		case n > 0:
			fmt.Printf("  tables:    %d %s %d bytes, and save %.1f%% against %d bytes without them\n",
				n, what, r.StoredTables, float64(r.Phrases-r.Size)*100/float64(r.Phrases), r.Phrases)
		case *tables > 0 && !*classic:
			fmt.Println("  tables:    none")
		}
		switch {
		case stream && *whole:
			all := r.Size + int64(4+len(d.Bytes()))
			fmt.Printf("  in stream: the dictionary takes %d bytes in a stream that includes it (mz c -dict): %d bytes with the blocks above, %+.1f%% against the blocks without it\n",
				4+len(d.Bytes()), all, float64(all-r.Without)*100/float64(r.Without))
		case stream:
			fmt.Printf("  in stream: the dictionary takes %d bytes in a stream that includes it (mz c -dict)\n", 4+len(d.Bytes()))
		}
		fmt.Printf("-> %s\n", name)
	}
}

// refuseInput exits if the output name is one of the input files, which writing it would truncate.
func refuseInput(files []string, name string) {
	if slices.ContainsFunc(files, func(f string) bool { return samePath(f, name) }) {
		exitErr(fmt.Errorf("output %q would overwrite an input", name))
	}
}

// dictFlags returns the options of fs given that shape a dictionary, other than -level, as -name=value.
func dictFlags(fs *flag.FlagSet) string {
	var opts []string
	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "size", "bs", "train", "effort", "phrases", "phrases.min", "phrases.size", "phrases.anylevel", "tables", "whole", "classic", "from":
			opts = append(opts, "-"+f.Name+"="+f.Value.String())
		}
	})
	return strings.Join(opts, " ")
}

// withComment returns d with the comment of mz: the version and the date, the lines that say how d was made,
// then the user's text, unless that is empty.
// The user's text was checked before (checkComment), so if what mz adds makes the comment too long, d gets the
// user's text alone, rather than failing after a long build.
func withComment(d *minlz.Dict, lines []string, user string) *minlz.Dict {
	lines = append([]string{fmt.Sprintf("Made by mz v%s on %s", version, time.Now().UTC().Format("2006-01-02 15:04 UTC"))}, lines...)
	for i, l := range lines {
		// File names need not be UTF-8.
		lines[i] = strings.ToValidUTF8(l, "�")
	}
	if user != "" {
		lines = append(lines, user)
	}
	cd, err := d.WithComment(strings.Join(lines, "\n"))
	if err != nil {
		fmt.Fprintln(os.Stderr, "The comment holds only the text of -comment: with how mz made the dictionary, it is too long")
		cd, err = d.WithComment(user)
	}
	exitErr(err)
	return cd
}

// addLine returns the comment c with the line text after it.
func addLine(c, text string) string {
	if c != "" && !strings.HasSuffix(c, "\n") {
		c += "\n"
	}
	return c + text
}

// checkComment exits unless text can be a comment, before anything takes long.
func checkComment(text string) {
	d, err := minlz.NewDict(nil, -1)
	exitErr(err)
	_, err = d.WithComment(text)
	exitErr(err)
}

// cutString returns s, cut to at most n bytes followed by "...", at a character.
func cutString(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n] + "..."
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

// dictLevel returns the level of an 'mz c' level option, of SIMD blocks unless classic.
func dictLevel(name string, classic bool) (int, error) {
	levels := map[string][2]int{
		"xfast": {minlz.LevelSuperFastSIMD, minlz.LevelSuperFast},
		"1":     {minlz.LevelFastestSIMD, minlz.LevelFastest},
		"2":     {minlz.LevelBalancedSIMD, minlz.LevelBalanced},
		"3":     {minlz.LevelSmallestSIMD, minlz.LevelSmallest},
		"ultra": {minlz.LevelUltraSIMD, minlz.LevelUltra},
		// Undocumented aliases, by the numbers of the levels.
		"-1": {minlz.LevelSuperFastSIMD, minlz.LevelSuperFast},
		"4":  {minlz.LevelUltraSIMD, minlz.LevelUltra},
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

// dictPieces returns the samples of files: each piece of step bytes of them, or with step = 0 each file,
// cut into pieces of maxFile bytes if larger. If they hold more than budget bytes, pieces spread evenly over
// the input are taken, or where that takes fewer than the 2 a build needs, the pieces that fit, in their order.
func dictPieces(files []string, step, budget, maxFile int64) []samplePiece {
	sizes := make([]int64, len(files))
	var total int64
	for i, name := range files {
		st, err := os.Stat(name)
		exitErr(err)
		if !st.Mode().IsRegular() {
			exitErr(fmt.Errorf("%s is not a regular file", name))
		}
		sizes[i] = st.Size()
		total += sizes[i]
	}
	var pieces []samplePiece
	var seen, taken int64
	for i := range files {
		s := cmp.Or(step, min(sizes[i], maxFile))
		for off := int64(0); off < sizes[i]; off += s {
			l := min(s, sizes[i]-off)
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
	if len(pieces) >= 2 {
		return pieces
	}
	// Pieces of uneven sizes: small ones are passed before the budget's share allows them, and large ones don't fit.
	pieces, taken = pieces[:0], 0
	for i := range files {
		s := cmp.Or(step, min(sizes[i], maxFile))
		for off := int64(0); off < sizes[i]; off += s {
			if l := min(s, sizes[i]-off); taken+l <= budget {
				pieces = append(pieces, samplePiece{i, off, l})
				taken += l
			}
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

func mainDictConvert(args []string) {
	var (
		fs = flag.NewFlagSet("dict convert", flag.ExitOnError)

		from    = fs.String("from", "auto", "Input format: auto, zstd, s2 or raw")
		out     = fs.String("o", "", "Output file. Default: <id>"+minlzDictExt+" in the current directory")
		comment = fs.String("comment", "", "Text to add to the comment of the dictionary")
		quiet   = fs.Bool("q", false, "Don't write any output to terminal, except errors")
		help    = fs.Bool("help", false, "Display help")
	)
	fs.Usage = func() {
		w := fs.Output()
		_, _ = fmt.Fprintln(w, `Converts a zstd, S2 or raw dictionary to a MinLZ dictionary.

The dictionary gets the last 128 KiB of the content, and the repeat offset of
zstd and S2 dictionaries if it points into those bytes. Tables are not converted.
-from auto takes MinLZ dictionaries as they are, detects zstd dictionaries,
and takes anything else as raw content. S2 dictionaries can't be detected,
so they need -from s2.

The dictionary gets a comment that says how it was made: the version of mz, the
date, the options and the input. A MinLZ dictionary keeps its comment.
-comment adds text to the comment. 'mz dict comment' shows and changes comments.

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
	checkComment(*comment)
	in := fs.Arg(0)
	b, err := readFileMax(in, maxConvertFile)
	exitErr(err)
	format := *from
	if format == "auto" {
		_, err := minlz.ParseDict(b)
		switch {
		// The ID of a dictionary with a comment doesn't hash all of it.
		case err == nil, len(b) >= 8 && xxh3.Hash(b[8:]) == binary.LittleEndian.Uint64(b):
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
		cmd := strings.TrimSpace("mz dict convert " + dictFlags(fs))
		d = withComment(d, []string{cmd, fmt.Sprintf("Input: %s, %d bytes: %s", in, len(b), what)}, *comment)
	} else if *comment != "" {
		d, err = d.WithComment(addLine(d.Comment(), *comment))
		exitErr(err)
	}
	name := cmp.Or(*out, dictFileName(d.ID()))
	if samePath(in, name) {
		exitErr(fmt.Errorf("output %q would overwrite the input", name))
	}
	st, err := os.Stat(in)
	exitErr(err)
	writeDict(d, name, false, st.Mode())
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

// commentLines returns the comment c as mz dict info shows it: its lines aligned after the first,
// those with characters that aren't printable quoted, or "none".
func commentLines(c string) string {
	if c == "" {
		return "none"
	}
	return strings.Join(printableLines(c), "\n                ")
}

// printableLines returns the lines of the comment c, those with characters that aren't printable quoted,
// so a comment can't send control sequences to a terminal.
func printableLines(c string) []string {
	lines := strings.Split(strings.TrimSuffix(c, "\n"), "\n")
	for i, l := range lines {
		if strings.ContainsFunc(l, func(r rune) bool { return !unicode.IsPrint(r) && r != '\t' }) {
			lines[i] = strconv.Quote(l)
		}
	}
	return lines
}

func mainDictComment(args []string) {
	var (
		fs = flag.NewFlagSet("dict comment", flag.ExitOnError)

		set  = fs.String("set", "", "Replace the comment with this text")
		add  = fs.String("add", "", "Add this text to the comment, as a line of its own")
		drop = fs.Bool("clear", false, "Remove the comment")
		help = fs.Bool("help", false, "Display help")
	)
	fs.Usage = func() {
		w := fs.Output()
		_, _ = fmt.Fprintln(w, `Shows the comment of a dictionary, or changes it.

A comment is text about the dictionary, up to 16384 bytes of UTF-8.
'mz dict build' and 'mz dict convert' write how they made the dictionary.
Changing the comment writes the file again under the same name: the ID of
the dictionary stays the same, so compressed data still finds it as <id>`+minlzDictExt+`.
Streams that include the dictionary leave its comment out.
Lines with characters that aren't printable are shown quoted, as in Go;
'mz dict info -save' writes the comment as it is.

Options:`)
		fs.PrintDefaults()
		fmt.Fprintf(w, "\nUsage: %v dict comment [options] <file>\n", os.Args[0])
	}
	fs.Parse(args)
	if *help || fs.NArg() != 1 {
		fs.Usage()
		if *help {
			os.Exit(0)
		}
		os.Exit(1)
	}
	var changes []string
	fs.Visit(func(f *flag.Flag) {
		if f.Name != "help" && (f.Name != "clear" || *drop) {
			changes = append(changes, f.Name)
		}
	})
	if len(changes) > 1 {
		exitErr(errors.New("give one of -set, -add and -clear"))
	}
	name := fs.Arg(0)
	d := loadDict(name)
	text := d.Comment()
	if len(changes) == 0 {
		if text != "" {
			fmt.Println(strings.Join(printableLines(text), "\n"))
		}
		return
	}
	switch changes[0] {
	case "set":
		text = *set
	case "add":
		text = addLine(text, *add)
	case "clear":
		text = ""
	}
	d, err := d.WithComment(text)
	exitErr(err)
	// As mz c does in place: a file beside it, renamed over it. Renamed over a link, it would replace the link
	// and leave the dictionary unchanged, so it goes beside the file that the link names.
	name, err = filepath.EvalSymlinks(name)
	exitErr(err)
	st, err := os.Stat(name)
	exitErr(err)
	f := createTemp(name, minlzDictExt, st.Mode())
	_, err = f.Write(d.Bytes())
	exitErr(err)
	closeOutput(nil, f, true)
	exitErr(replaceFile(f.Name(), name, st.Mode()))
	outputs = nil
}

func mainDictInfo(args []string) {
	var (
		fs     = flag.NewFlagSet("dict info", flag.ExitOnError)
		show   = fs.String("show", "", "Also show these parts: content, phrases or tables, comma-separated, or all")
		asHex  = fs.Bool("hex", false, "Show the content as a hex dump")
		nLines = fs.Int("n", 0, "Show at most this many lines of the content, and phrases of the phrase book. 0 shows all")
		save   = fs.String("save", "", "Write the parts of the dictionaries to files in this directory")
		safe   = fs.Bool("safe", false, "Do not overwrite existing files")
		help   = fs.Bool("help", false, "Display help")
	)
	fs.Usage = func() {
		w := fs.Output()
		_, _ = fmt.Fprintln(w, `Shows the ID, size, parts and comment of dictionaries, and whether they are valid.
The exit code is 2 if any is not. Lines of the comment with characters that
aren't printable are shown quoted, as in Go.

With -show, it also shows the parts themselves:
  content  The content that compressed data copies from: as text, 64 bytes per
           line, with the bytes other than printable ASCII escaped, or with
           -hex as a hex dump. ^ marks the repeat position: a repeat at the start of a
           block copies from there.
  phrases  The phrases of the phrase book, which compressed data copies by
           number. 'mz dict build' puts the most used first.
  tables   The tables that SIMD blocks can code their streams with: the values
           that get codes of each length in bits.

-save writes the parts to files named by the ID of the dictionary, to look at
or to use elsewhere. Parts that a dictionary doesn't have get no file:
  <id>.txt          What mz dict info shows of it, with its repeat position.
  <id>.content      The content as it is. 'mz dict convert -from raw' makes a
                    dictionary of content alone of it.
  <id>.phrases.txt  The phrases of the phrase book in their order, one per line,
                    quoted as in Go, so strconv.Unquote reads them back.
  <id>.tables.txt   The tables, as -show tables shows them.
  <id>.comment.txt  The comment as it is.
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
	parts.inputs = globFiles(fs.Args())
	valid := true
	for _, name := range parts.inputs {
		b, err := readFileMax(name, maxDictFile)
		if int64(len(b)) > maxDictFile {
			// Larger than any dictionary, so it is not one, as a file that doesn't parse.
			fmt.Printf("%s:\n  Valid:        no, %v\n", name, err)
			valid = false
			continue
		}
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
			phrases = fmt.Sprintf("%d phrases, %d bytes", i.PhraseEntries, i.PhraseBytes)
		}
		fmt.Fprintf(&sum, "  Content:      %d bytes\n", i.ContentSize)
		fmt.Fprintf(&sum, "  Repeat:       %s\n", repeatString(i.RepeatPosition))
		fmt.Fprintf(&sum, "  Tables:       %s\n", tables)
		fmt.Fprintf(&sum, "  Phrase book:  %s\n", phrases)
		fmt.Fprintf(&sum, "  Comment:      %s\n", commentLines(d.Comment()))
		fmt.Fprintf(&sum, "  Valid:        yes\n")
		fmt.Print(sum.String())
		if parts.save != "" {
			st, err := os.Stat(name)
			exitErr(err)
			parts.mode = st.Mode()
		}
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
A file that already holds the dictionary is kept, with its comment, as streams
include dictionaries without comments. Dictionaries that streams only name are
listed on stderr.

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
	files := globFiles(fs.Args())
	for _, name := range files {
		extractDicts(name, *dir, *safe, *quiet, seen, files)
	}
}

// extractDicts writes the dictionaries that the streams of the file name include to dir,
// and lists the ones they only name, unless seen has them. It writes none over a file of inputs.
func extractDicts(name, dir string, safe, quiet bool, seen map[uint64]bool, inputs []string) {
	rc, size, mode := openFile(name, false)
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
		// The stream of empty input is its EOF chunk alone.
		case off == 0 && (typ != chunkTypeStreamID || n < 6 || n > 16) && (typ != chunkEOF || n > binary.MaxVarintLen64):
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
		case off == 0 && typ == chunkTypeStreamID && string(body[:5]) != "MinLz":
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
			if sameDict(file, d) {
				if !quiet {
					fmt.Printf("%s: holds the dictionary from %s at offset %d already, kept\n", file, name, off)
				}
				continue
			}
			refuseInput(inputs, file)
			writeDict(d, file, safe, mode)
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

// intSize converts a size that the range check of its flag passed. The check here is for static analysis,
// which doesn't see that exitErr ends mz.
func intSize(v int64) int {
	if v < 0 || v > math.MaxInt32 {
		exitErr(fmt.Errorf("size %d out of range", v))
		return 0
	}
	return int(v)
}

// sampleFiles returns the files that the patterns match, with a directory standing for the regular files below it,
// each once, sorted by their bytes: the same files build the same dictionary, however the shell or the patterns order them.
func sampleFiles(patterns []string) []string {
	var files []string
	seen := map[string]int{}
	add := func(name string) {
		// The same file can be named as s/f and, in a directory, as s.
		key, err := filepath.Abs(name)
		exitErr(err)
		if i, ok := seen[key]; ok {
			// The sort goes by the name, which must not depend on the order of the names.
			files[i] = min(files[i], name)
			return
		}
		seen[key] = len(files)
		files = append(files, name)
	}
	for _, name := range globFiles(patterns) {
		st, err := os.Stat(name)
		exitErr(err)
		if !st.IsDir() {
			add(name)
			continue
		}
		// WalkDir doesn't follow a link that it starts at.
		dir, err := filepath.EvalSymlinks(name)
		exitErr(err)
		exitErr(filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
			if err == nil && d.Type().IsRegular() {
				add(path)
			}
			return err
		}))
	}
	if len(files) == 0 {
		exitErr(fmt.Errorf("no files in %s", strings.Join(patterns, " ")))
	}
	slices.Sort(files)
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

// writeDict writes d, made from input with mode in, to the file name.
func writeDict(d *minlz.Dict, name string, safe bool, in os.FileMode) {
	writeDictFile(name, safe, in, d.Bytes())
}

// dictMode is the mode of a file that holds bytes of input with mode in: 0644 without the read permissions in
// lacks. Unlike mz c, write and execute bits don't carry over, so that a dictionary of read-only samples, such
// as the files of the Go module cache, can be written again.
func dictMode(in os.FileMode) os.FileMode {
	return 0o200 | in&0o444
}

// writeDictFile writes b, bytes of input with mode in, to the file name. A file that exists keeps its mode,
// less the read permissions that in lacks. A file that loses some is replaced by a new file, since readers that
// have it open keep their access after a chmod. The new file is written beside it and renamed over it,
// so that the old file stays if writing fails.
func writeDictFile(name string, safe bool, in os.FileMode, b []byte) {
	mode, replace := dictMode(in), false
	if st, err := os.Stat(name); err == nil && !safe && st.Mode().IsRegular() {
		mode = st.Mode().Perm() &^ (0o444 &^ in)
		replace = mode != st.Mode().Perm()
	}
	var f *os.File
	target := name
	if replace {
		// Through a link, the file it names is replaced, and the link kept.
		var err error
		target, err = filepath.EvalSymlinks(name)
		exitErr(err)
		refuseInput(dictFiles, target)
		// A file that can't be overwritten isn't replaced either.
		g, err := os.OpenFile(target, os.O_WRONLY, 0)
		exitErr(err)
		g.Close()
		f, err = os.CreateTemp(filepath.Dir(target), "."+filepath.Base(target)+".*")
		exitErr(err)
		outputs = append(outputs, f)
		exitErr(f.Chmod(mode))
	} else {
		f = createOutput(name, mode, safe)
	}
	_, err := f.Write(b)
	exitErr(err)
	closeOutput(nil, f, false)
	if replace {
		exitErr(os.Rename(f.Name(), target))
	}
	outputs = nil
}

// sameDict reports whether the file name holds d, maybe with another comment.
func sameDict(name string, d *minlz.Dict) bool {
	b, err := readFileMax(name, maxDictFile)
	if err != nil {
		return false
	}
	have, err := minlz.ParseDict(b)
	return err == nil && have.ID() == d.ID()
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
	dictFiles = append(dictFiles, name)
	return d
}

// loadDicts returns the dictionaries of -dict files, a comma-separated list, and checks that -dict.dir dir is a directory.
func loadDicts(files, dir string) []*minlz.Dict {
	var dicts []*minlz.Dict
	for name := range strings.SplitSeq(files, ",") {
		if name != "" {
			dicts = append(dicts, loadDict(name))
		}
	}
	if dir != "" {
		if st, err := os.Stat(dir); err != nil || !st.IsDir() {
			exitErr(fmt.Errorf("-dict.dir %q is not a directory", dir))
		}
	}
	return dicts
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
