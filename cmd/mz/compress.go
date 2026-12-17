// Copyright 2025 MinIO Inc.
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
	"bufio"
	"bytes"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/minio/minlz"
	"github.com/minio/minlz/cmd/internal/filepathx"
	"github.com/minio/minlz/cmd/internal/readahead"
)

func mainCompress(args []string) {
	var (
		fs = flag.NewFlagSet("compress", flag.ExitOnError)

		nocomp             = fs.Bool("0", false, "Perform no compression")
		superFast          = fs.Bool("xfast", false, "Compress fastest, with a major compression loss")
		faster             = fs.Bool("1", false, "Compress faster, but with a minor compression loss")
		_                  = fs.Bool("2", true, "Default compression speed")
		slower             = fs.Bool("3", false, "Compress more, but a lot slower")
		ultra              = fs.Bool("ultra", false, "Compress the most, about 20 times slower than -3, up to 75 times on very compressible data. Needs about 180MB of memory per -cpu thread with 8MB blocks, 125MB with -classic")
		classic            = fs.Bool("classic", false, "Write classic MinLZ blocks, which all MinLZ decoders can read. Without it, SIMD blocks are written, which need a decoder for MinLZ format specification v1.1. With -dict, both need v1.2")
		simdDelta          = fs.Bool("simd.delta", false, "Store SIMD literals as deltas, mainly for binary data. Not with -classic, -0, -3 or -ultra, which decide themselves")
		encOpts            = fs.String("enc.opts", "", encOptsUsage)
		dictFile           = fs.String("dict", "", "Compress with the dictionary in this file. Streams include it, so they decompress without the file")
		dictByID           = fs.Bool("dict.id", false, "With -dict, streams only name the dictionary, so decompressing them needs the dictionary file too")
		recomp             = fs.Bool("recomp", false, "Recompress MinLZ, Snappy or S2 input")
		blockSize          = fs.String("bs", "8M", "Max block size. Examples: 64K, 256K, 1M, 8M. Must be power of two and <= 8MB")
		index              = fs.Bool("index", true, "Add seek index")
		padding            = fs.String("pad", "1", "Pad size to a multiple of this value, Examples: 500, 64K, 256K, 1M, 4M, etc")
		searchTable        = fs.Bool("search", false, "Add search table")
		searchLen          = fs.Int("search.len", 6, "Add search tables with given match length (1-8)")
		searchPfx          = fs.String("search.prefixes", "", "Search table prefix bytes (e.g. '=', '=:')")
		searchPfxEsc       = fs.String("search.prefixes.esc", "", prefixesEscUsage)
		searchPfxString    = fs.String("search.prefix", "", "Single value longer prefix, eg 'id:\\\"'")
		searchExtras       = fs.Int("search.extras", 0, "Requires -search.prefix: emit Extras+1 windows per prefix occurrence (0-15). matchLen+extras must be <= 16")
		searchMax          = fs.Int("search.max", 75, "Discards search table entries with a population percentage higher than this")
		searchLim          = fs.Int("search.lim", 25, "Stops reducing search tables when reduced population exceeds this percentage. Auto-tightened to 10 when a prefix is set, unless explicitly overridden.")
		searchUncompressed = fs.Bool("search.uncompressed", false, "Disable per-block search-table compression (default emits 0x46 chunks)")
		searchCompSkip     = fs.Float64("search.compress.skip", 10.0, "Skip search table compression when |popcount - 50%| < this percentage")
		searchSidecar      = fs.Bool("search.sidecar", false, "Emit search index to a sidecar file (<output>"+minlzSidecarExt+", for a link beside the file it names) instead of inline in the main stream")

		// Shared
		block  = fs.Bool("block", false, "Use as a single block. Will load content into memory. Max 8MB.")
		safe   = fs.Bool("safe", false, "Do not overwrite output files")
		cpu    = fs.Int("cpu", runtime.GOMAXPROCS(0), "Maximum number of threads to use")
		stdout = fs.Bool("c", false, "Write all output to stdout. Multiple input files will be concatenated")
		out    = fs.String("o", "", "Write output to another file. Single input file only")
		remove = fs.Bool("rm", false, "Delete source file(s) after success")
		quiet  = fs.Bool("q", false, "Don't write any output to terminal, except errors")
		bench  = fs.Int("bench", 0, "Run benchmark n times. With -dict, also without the dictionary, to compare. No output will be written")
		verify = fs.Bool("verify", false, "Verify files, but do not write output")
		help   = fs.Bool("help", false, "Display help")
	)
	fs.Usage = func() {
		w := fs.Output()
		_, _ = fmt.Fprintln(w, `Compresses all files supplied as input separately.
Output files are written as 'filename.ext`+minlzExt+`.
By default output files will be overwritten.
Use - as the only file name to read from stdin and write to stdout.

Wildcards are accepted: testdir/*.txt will compress all files in testdir ending with .txt
Directories can be wildcards as well. testdir/*/*.txt will match testdir/subdir/b.txt

File names beginning with 'http://' and 'https://' will be downloaded and compressed.
Only http response code 200 is accepted.

Options:`)
		fs.PrintDefaults()
		fmt.Fprintf(w, "\nUsage: %v c [options] <input>\n", os.Args[0])
	}
	fs.Parse(args)
	args = fs.Args()

	sz, err := toSize(*blockSize)
	exitErr(err)
	pad, err := toSize(*padding)
	exitErr(err)
	// Bound-check sz/pad before any int(...) narrowing — toSize returns
	// int64 from strconv.ParseInt; on 32-bit platforms an unchecked
	// conversion would silently overflow. MinLZ caps both at MaxBlockSize.
	if sz < 0 || sz > minlz.MaxBlockSize {
		exitErr(fmt.Errorf("-bs out of range: must be 1B..%dB", minlz.MaxBlockSize))
	}
	if pad < 0 || pad > minlz.MaxBlockSize {
		exitErr(fmt.Errorf("-pad out of range: must be 0..%dB", minlz.MaxBlockSize))
	}
	blockSizeInt := int(sz)
	padInt := int(pad)
	if *help {
		fs.Usage()
		os.Exit(0)
	}
	if len(args) == 0 || (*slower && *faster) {
		fs.Usage()
		os.Exit(1)
	}
	level := minlz.LevelBalanced
	if *faster {
		level = minlz.LevelFastest
	}
	if *slower {
		level = minlz.LevelSmallest
	}
	if *ultra {
		level = minlz.LevelUltra
	}
	if *superFast {
		level = minlz.LevelSuperFast
	}
	if *nocomp {
		level = minlz.LevelUncompressed
	}
	if *simdDelta && (*classic || level == minlz.LevelUncompressed || level == minlz.LevelSmallest || level == minlz.LevelUltra) {
		exitErr(errors.New("-simd.delta cannot be used with -classic, -0, -3 or -ultra"))
	}
	if !*classic {
		switch level {
		case minlz.LevelSuperFast:
			level = minlz.LevelSuperFastSIMD
		case minlz.LevelFastest:
			level = minlz.LevelFastestSIMD
		case minlz.LevelBalanced:
			level = minlz.LevelBalancedSIMD
		case minlz.LevelSmallest:
			level = minlz.LevelSmallestSIMD
		case minlz.LevelUltra:
			level = minlz.LevelUltraSIMD
		}
		if *simdDelta {
			level |= minlz.LevelSIMDDelta
		}
	}
	steps, err := parseEncOpts(*encOpts)
	exitErr(err)
	eo := steps.opts()
	opts := []minlz.WriterOption{minlz.WriterBlockSize(blockSizeInt), minlz.WriterConcurrency(*cpu), minlz.WriterPadding(padInt), minlz.WriterLevel(level), minlz.WriterAddIndex(*index)}
	if len(eo) > 0 {
		opts = append(opts, minlz.WriterEncodeOptions(eo...))
	}
	var dict *minlz.Dict
	var dictOpt minlz.WriterOption
	if *dictFile != "" {
		dict = loadDict(*dictFile)
		dictOpt = minlz.WriterDict(dict)
		if *dictByID {
			dictOpt = minlz.WriterDictID(dict)
		}
	} else if *dictByID {
		exitErr(errors.New("-dict.id requires -dict"))
	}
	if *searchTable {
		pfx, err := searchPrefixBytes(*searchPfx, *searchPfxEsc)
		exitErr(err)
		if len(*searchPfxString) > 0 && len(pfx) > 0 {
			exitErr(fmt.Errorf("cannot use -search.prefix with -search.prefixes or -search.prefixes.esc"))
		}
		if *searchLen < 1 || *searchLen > 8 {
			exitErr(fmt.Errorf("search length must be between 1 and 8"))
		}
		if *searchMax < 1 || *searchMax > 100 {
			exitErr(fmt.Errorf("search max must be between 1 and 100"))
		}
		if *searchLim < 1 || *searchLim > 100 {
			exitErr(fmt.Errorf("search limit must be between 1 and 100"))
		}
		cfg := minlz.NewSearchTableConfig().WithMatchLen(*searchLen).WithMaxPopulation(*searchMax)
		// With -search.extras > 0 we route -search.prefix to a long prefix
		// (type 4) even if it is a single byte — extras only applies to type 4.
		useLongPrefix := *searchExtras > 0
		if len(*searchPfxString) > 0 {
			if useLongPrefix || len(*searchPfxString) > 1 {
				cfg = cfg.WithLongPrefix([]byte(*searchPfxString))
			} else {
				cfg = cfg.WithBytePrefix((*searchPfxString)[0])
			}
		} else if len(pfx) > 0 {
			cfg = cfg.WithBytePrefix(pfx...)
		}
		if *searchExtras != 0 {
			if *searchExtras < 0 || *searchExtras > 15 {
				exitErr(fmt.Errorf("search extras must be 0-15"))
			}
			if *searchLen+*searchExtras > 16 {
				exitErr(fmt.Errorf("matchLen+extras must be <= 16, got matchLen=%d extras=%d", *searchLen, *searchExtras))
			}
			if len(*searchPfxString) == 0 {
				exitErr(fmt.Errorf("-search.extras requires -search.prefix"))
			}
			cfg = cfg.WithExtras(*searchExtras)
		}
		searchLimSet := false
		searchCompSkipSet := false
		fs.Visit(func(f *flag.Flag) {
			switch f.Name {
			case "search.lim":
				searchLimSet = true
			case "search.compress.skip":
				searchCompSkipSet = true
			}
		})
		if searchLimSet {
			cfg = cfg.WithMaxReducedPopulation(*searchLim)
		}
		switch {
		case *searchUncompressed && searchCompSkipSet:
			exitErr(errors.New("-search.uncompressed conflicts with -search.compress.skip"))
		case *searchUncompressed:
			cfg = cfg.WithoutCompression()
		case searchCompSkipSet:
			cfg = cfg.WithCompression(minlz.CompressedSearchSkipPct(*searchCompSkip))
		}
		opts = append(opts, minlz.WriterSearchTable(cfg))
	} else if *searchSidecar {
		exitErr(errors.New("-search.sidecar requires -search"))
	}
	if *searchSidecar {
		if *stdout {
			exitErr(errors.New("-search.sidecar is incompatible with -c (stdout): nowhere to put the sidecar"))
		}
		if *bench > 0 {
			exitErr(errors.New("-search.sidecar is incompatible with -bench"))
		}
	}
	// plain compresses without the dictionary, which -bench compares with.
	var plain *minlz.Writer
	if dict != nil {
		if *bench > 0 {
			plain = minlz.NewWriter(nil, opts...)
		}
		opts = append(opts, dictOpt)
	}
	wr := minlz.NewWriter(nil, opts...)
	if !*block {
		// The writer keeps the error of an option it refused, such as a block size too small for the
		// dictionary: report it before an output is created, which the failure would then remove.
		exitErr(wr.SetSidecar(nil))
	}

	// No args, use stdin/stdout
	if len(args) == 1 && args[0] == "-" {
		if *block {
			exitErr(errors.New("-block cannot be used with stdin"))
		}
		if *bench > 0 {
			exitErr(errors.New("-bench cannot be used with stdin"))
		}
		// Catch interrupt, so we don't exit at once.
		// os.Stdin will return EOF, so we should be able to get everything.
		signal.Notify(make(chan os.Signal, 1), os.Interrupt)
		var dstFile, sideFile *os.File
		var bw, sbw *bufio.Writer
		if len(*out) == 0 {
			if *searchSidecar {
				exitErr(errors.New("-search.sidecar requires -o when reading stdin"))
			}
			wr.Reset(os.Stdout)
		} else {
			refuseStdin(*out)
			// Named once: creating the output can create the file that a link names, which changes the name.
			sideName := sidecarName(*out)
			if *searchSidecar {
				refuseStdin(sideName)
				// createOutput refuses it too, but after creating the main output, which the failure removes.
				refuseInput(dictFiles, sideName)
			}
			dstFile = createOutput(*out, os.ModePerm, *safe)
			bw = bufio.NewWriterSize(dstFile, blockSizeInt*2)
			wr.Reset(bw)
			if *searchSidecar {
				sideFile = createOutput(sideName, os.ModePerm, *safe)
				sbw = bufio.NewWriterSize(sideFile, 64<<10)
				exitErr(wr.SetSidecar(sbw))
			}
		}
		_, err = wr.ReadFrom(os.Stdin)
		exitErr(err)
		exitErr(wr.Close())
		closeOutput(bw, dstFile, false)
		closeOutput(sbw, sideFile, false)
		return
	}
	var files []string

	for _, pattern := range args {
		if isHTTP(pattern) {
			files = append(files, pattern)
			continue
		}
		found, err := filepathx.Glob(pattern)
		exitErr(err)
		if len(found) == 0 {
			exitErr(fmt.Errorf("unable to find file %v", pattern))
		}
		files = append(files, found...)
	}

	*quiet = *quiet || *stdout
	if *bench > 0 {
		err = runBench(files, block, quiet, err, bench, level, cpu, verify, wr, plain, dict, eo)
		return
	}
	ext := minlzExt
	if *block {
		ext = ".mzb"
	}
	if *out != "" && len(files) > 1 {
		exitErr(errors.New("-out parameter can only be used with one input"))
	}
	if *remove && *dictFile != "" && (*dictByID || *block) {
		for _, f := range files {
			if samePath(f, *dictFile) {
				exitErr(fmt.Errorf("-rm would remove %s, which decompressing the output needs", f))
			}
		}
	}
	streamOpts := streamCompressOpts{
		recomp:        *recomp,
		ext:           ext,
		outFile:       *out,
		quiet:         *quiet,
		stdout:        *stdout,
		remove:        *remove,
		cpu:           *cpu,
		safe:          *safe,
		blockSize:     blockSizeInt,
		verify:        *verify,
		searchSidecar: *searchSidecar,
		wr:            wr,
		dict:          dict,
	}
	for _, filename := range files {
		if *block {
			processBlock(recomp, filename, ext, out, quiet, err, stdout, safe, level, verify, remove, dict, eo)
		} else {
			processStream(filename, streamOpts)
		}
	}
}

// streamCompressOpts is the configuration for processStream — fields are
// populated once in mainCompress from CLI flags. blockSize is the
// already-bound-checked max block size in bytes (≤ minlz.MaxBlockSize).
type streamCompressOpts struct {
	recomp        bool
	ext           string
	outFile       string
	quiet         bool
	stdout        bool
	remove        bool
	cpu           int
	safe          bool
	blockSize     int
	verify        bool
	searchSidecar bool
	wr            *minlz.Writer
	dict          *minlz.Dict // The dictionary of wr, if any, which verifying needs.
}

func processStream(filename string, o streamCompressOpts) {
	var closeOnce sync.Once
	outFileBase := filename
	if o.recomp {
		switch {
		case strings.HasSuffix(outFileBase, minlzExt):
			outFileBase = strings.TrimSuffix(outFileBase, minlzExt)
		case strings.HasSuffix(outFileBase, s2Ext):
			outFileBase = strings.TrimSuffix(outFileBase, s2Ext)
		case strings.HasSuffix(outFileBase, snappyExt):
			outFileBase = strings.TrimSuffix(outFileBase, snappyExt)
		case strings.HasSuffix(outFileBase, ".snappy"):
			outFileBase = strings.TrimSuffix(outFileBase, ".snappy")
		}
	}
	dstFilename := cleanFileName(fmt.Sprintf("%s%s", outFileBase, o.ext))
	if o.outFile != "" {
		dstFilename = o.outFile
	}
	if !o.quiet {
		fmt.Print("Compressing ", filename, " -> ", dstFilename)
	}

	inPlace := !o.stdout && samePath(filename, dstFilename)
	if inPlace {
		if o.remove {
			exitErr(errors.New("cannot remove when input = output"))
		}
		if o.safe {
			exitErr(errors.New("destination file exists"))
		}
		// Renamed over a link, the output would replace the link and leave the file it names unchanged.
		name, err := filepath.EvalSymlinks(dstFilename)
		exitErr(err)
		dstFilename = name
	}
	sideName := sidecarName(dstFilename)
	if !o.stdout && o.searchSidecar && samePath(filename, sideName) {
		exitErr(errors.New("sidecar output would overwrite the input"))
	}
	if o.searchSidecar {
		// createOutput refuses it too, but after creating the main output, which the failure removes.
		refuseInput(dictFiles, sideName)
	}

	// Input file.
	file, _, mode := openFile(filename, false)
	defer closeOnce.Do(func() { file.Close() })
	src, err := readahead.NewReaderSize(file, o.cpu+1, 1<<20)
	exitErr(err)
	defer src.Close()
	rc := &rCounter{
		in: src,
	}
	if !o.quiet {
		// We only need to count for printing
		src = rc
	}
	if o.recomp {
		ropts := []minlz.ReaderOption{minlz.ReaderDictResolver(dictResolver(&filename, ""))}
		if o.dict != nil {
			ropts = append(ropts, minlz.ReaderDicts(o.dict))
		}
		dec := minlz.NewReader(src, ropts...)
		pr, pw := io.Pipe()
		go func() {
			_, err := dec.DecodeConcurrent(pw, o.cpu)
			pw.CloseWithError(err)
		}()
		src = pr
	}

	var out io.Writer
	var dstFile, sideFile *os.File
	var bw, sbw *bufio.Writer
	switch {
	case o.stdout:
		out = os.Stdout
	case inPlace:
		refuseInput(dictFiles, dstFilename)
		dstFile = createTemp(dstFilename, o.ext, mode)
	default:
		dstFile = createOutput(dstFilename, mode, o.safe)
	}
	if dstFile != nil {
		bw = bufio.NewWriterSize(dstFile, o.blockSize*2)
		out = bw
	}
	out, errFn := verifyTo(out, o.verify, o.quiet, o.cpu, o.dict)
	wc := wCounter{out: out}
	start := time.Now()
	o.wr.Reset(&wc)
	defer o.wr.Close()
	var sideCount *wCounter
	if o.searchSidecar {
		sideFile = createOutput(sideName, mode, o.safe)
		sbw = bufio.NewWriterSize(sideFile, 64<<10)
		sideCount = &wCounter{out: sbw}
		exitErr(o.wr.SetSidecar(sideCount))
	} else {
		// Clear any sidecar from a previous file in batch mode.
		exitErr(o.wr.SetSidecar(nil))
	}
	_, err = o.wr.ReadFrom(src)
	exitErr(err)
	err = o.wr.Close()

	exitErr(err)
	closeOutput(bw, dstFile, inPlace || o.remove)
	closeOutput(sbw, sideFile, false)
	if !o.quiet {
		input := rc.n
		elapsed := time.Since(start)
		mbpersec := (float64(input) / 1e6) / (float64(elapsed) / (float64(time.Second)))
		pct := float64(wc.n) * 100 / float64(input)
		ratio := float64(input) / float64(wc.n)
		fmt.Printf(" %d -> %d [%.02f%% %.03f:1]; %.01fMB/s\n", input, wc.n, pct, ratio, mbpersec)
		if sideCount != nil {
			sidePct := float64(sideCount.n) * 100 / float64(input)
			fmt.Printf("Sidecar: %s %d bytes [%.03f%% of input]\n", sideName, sideCount.n, sidePct)
		}
	}
	exitErr(errFn())
	if inPlace {
		// Windows can't rename over a file that is still open.
		closeOnce.Do(func() { file.Close() })
		exitErr(replaceFile(dstFile.Name(), dstFilename, mode))
	}
	outputs = nil
	if o.remove {
		closeOnce.Do(func() {
			file.Close()
			if !o.quiet {
				fmt.Println("Removing", filename)
			}
			err := os.Remove(filename)
			exitErr(err)
		})
	}
}

// createTemp creates a temp file beside name, to be renamed over it once complete.
func createTemp(name, ext string, mode os.FileMode) *os.File {
	if !mode.IsRegular() {
		// The rename would replace a device or pipe with a regular file.
		exitErr(errors.New("cannot write in place to a non-regular file"))
	}
	if runtime.GOOS == "windows" && mode&0o200 == 0 {
		// replaceFile clears read-only on the file itself, so other names would lose it.
		n, err := hardLinks(name)
		exitErr(err)
		if n > 1 {
			exitErr(errors.New("cannot write in place to a read-only file with other hard links"))
		}
	}
	f, err := os.CreateTemp(filepath.Dir(name), ".tmp-*"+ext)
	exitErr(err)
	outputs = append(outputs, f)
	// CreateTemp makes it 0600; the renamed file should keep the input's mode.
	exitErr(f.Chmod(mode.Perm()))
	return f
}

// replaceFile renames tmp over dst, which has mode. Windows refuses to replace
// a read-only file where Unix doesn't, so the attribute is lifted for the rename.
func replaceFile(tmp, dst string, mode os.FileMode) error {
	ro := runtime.GOOS == "windows" && mode&0o200 == 0
	if ro {
		if err := os.Chmod(dst, mode.Perm()|0o200); err != nil {
			return err
		}
	}
	err := os.Rename(tmp, dst)
	if err != nil && ro {
		os.Chmod(dst, mode.Perm())
	}
	return err
}

func processBlock(recomp *bool, filename string, ext string, outFile *string, quiet *bool, err error, stdout *bool, safe *bool, level int, verify *bool, remove *bool, dict *minlz.Dict, eo []minlz.EncodeOption) {
	if *recomp {
		exitErr(errors.New("cannot recompress blocks (yet)"))
	}
	func() {
		var closeOnce sync.Once
		dstFilename := cleanFileName(fmt.Sprintf("%s%s", filename, ext))
		if *outFile != "" {
			dstFilename = *outFile
		}
		inPlace := !*stdout && samePath(filename, dstFilename)
		if inPlace && *remove {
			exitErr(errors.New("cannot remove when input = output"))
		}
		if inPlace && *safe {
			exitErr(errors.New("destination file exists"))
		}
		if !*quiet {
			fmt.Print("Compressing ", filename, " -> ", dstFilename)
		}
		// Input file.
		file, _, mode := openFile(filename, false)
		defer closeOnce.Do(func() { file.Close() })
		inBytes := readBlock(file, level, dict)
		encode := func(dst, src []byte, level int) ([]byte, error) { return minlz.EncodeOpt(dst, src, level, eo...) }
		decode := minlz.Decode
		if dict != nil {
			encode = func(dst, src []byte, level int) ([]byte, error) { return dict.Encode(dst, src, level, eo...) }
			decode = dict.Decode
		}
		exitErr(err)

		var out io.Writer
		var dstFile *os.File
		switch {
		case *stdout:
			out = os.Stdout
		case inPlace:
			// As for streams: the output goes beside the file that a link names.
			dstFilename, err = filepath.EvalSymlinks(dstFilename)
			exitErr(err)
			refuseInput(dictFiles, dstFilename)
			dstFile = createTemp(dstFilename, ext, mode)
			out = dstFile
		default:
			dstFile = createOutput(dstFilename, mode, *safe)
			out = dstFile
		}
		start := time.Now()
		compressed, err := encode(nil, inBytes, level)
		exitErr(err)
		_, err = out.Write(compressed)
		exitErr(err)
		closeOutput(nil, dstFile, inPlace || *remove)
		if !*quiet {
			elapsed := time.Since(start)
			mbpersec := (float64(len(inBytes)) / 1e6) / (float64(elapsed) / (float64(time.Second)))
			pct := float64(len(compressed)) * 100 / float64(len(inBytes))
			ratio := float64(len(inBytes)) / float64(len(compressed))
			fmt.Printf(" %d -> %d [%.02f%% %.03f:1]; %.01fMB/s\n", len(inBytes), len(compressed), pct, ratio, mbpersec)
		}
		if *verify {
			got, err := decode(make([]byte, 0, len(inBytes)), compressed)
			exitErr(err)
			if !bytes.Equal(got, inBytes) {
				exitErr(fmt.Errorf("decoded content mismatch"))
			}
			if !*quiet {
				fmt.Print("... Verified ok.")
			}
		}
		if inPlace {
			closeOnce.Do(func() { file.Close() })
			exitErr(replaceFile(dstFile.Name(), dstFilename, mode))
		}
		outputs = nil
		if *remove {
			closeOnce.Do(func() {
				file.Close()
				if !*quiet {
					fmt.Println("Removing", filename)
				}
				err := os.Remove(filename)
				exitErr(err)
			})
		}
	}()
}

// readBlock returns the bytes of r, which must fit in a block, beside the content of dict unless level stores the block.
func readBlock(r io.Reader, level int, dict *minlz.Dict) []byte {
	// The bytes read count, as a download may not declare its size.
	b, err := io.ReadAll(io.LimitReader(r, minlz.MaxBlockSize+1))
	exitErr(err)
	if len(b) > minlz.MaxBlockSize {
		exitErr(errors.New("maximum block size of 8MB exceeded"))
	}
	// Stored blocks don't use the dictionary.
	if dict != nil && level != minlz.LevelUncompressed && len(b)+dict.ContentSize() > minlz.MaxBlockSize {
		exitErr(fmt.Errorf("maximum block size of 8MB minus the %d bytes of dictionary content exceeded", dict.ContentSize()))
	}
	return b
}

// runBench benchmarks wr, and with a dictionary also plain, which compresses without it.
func runBench(files []string, block *bool, quiet *bool, err error, bench *int, level int, cpu *int, verify *bool, wr, plain *minlz.Writer, dict *minlz.Dict, eo []minlz.EncodeOption) error {
	debug.SetGCPercent(10)
	var ropts []minlz.ReaderOption
	if dict != nil {
		ropts = append(ropts, minlz.ReaderDicts(dict))
	}
	dec := minlz.NewReader(nil, ropts...)
	for _, filename := range files {
		if *block {
			err = runBenchBlock(quiet, filename, err, bench, level, cpu, verify, wr, dict, eo)
		} else {
			err = runBenchStream(quiet, filename, err, bench, verify, wr, plain, dec, cpu)
		}
	}
	return err
}

// benchCompress compresses b with wr to buf, or discards the output without buf, and returns the size of the output
// and the time of a run, which it prints after label.
func benchCompress(quiet bool, label string, wr *minlz.Writer, b []byte, buf *bytes.Buffer) (int, time.Duration) {
	wc := wCounter{out: io.Discard}
	if buf != nil {
		wc.out = buf
	}
	if !quiet {
		fmt.Print(label)
	}
	runtime.GC()
	runs, elapsed := timeRuns(func() {
		if buf != nil {
			buf.Reset()
		}
		wc.n = 0
		wr.Reset(&wc)
		exitErr(wr.EncodeBuffer(b))
		exitErr(wr.Close())
	})
	if !quiet {
		input := len(b)
		mbpersec := (float64(input) / 1e6) / (float64(elapsed) / (float64(time.Second)))
		pct := float64(wc.n) * 100 / float64(input)
		ratio := float64(input) / float64(wc.n)
		fmt.Printf(" %d -> %d [%.02f%% %.03f:1]; %s, %.01fMB/s", input, wc.n, pct, ratio, runsString(runs, elapsed), mbpersec)
	}
	return wc.n, elapsed
}

// benchUnit is the time a block benchmark runs for each of -bench, and the least time of each step of a stream benchmark.
// The tests of mz, which only check that benchmarks run, shorten it. The benchmark loops run at least once, as a short
// time can pass before one starts.
var benchUnit = time.Second

// timeRuns runs f until it has run for at least benchUnit, and returns the number of runs and the time of each.
// A small input takes milliseconds, which noise and the resolution of the timer skew.
func timeRuns(f func()) (int, time.Duration) {
	start := time.Now()
	n := 0
	for n == 0 || time.Since(start) < benchUnit {
		f()
		n++
	}
	return n, time.Since(start) / time.Duration(n)
}

// runsString returns the time of each of n runs, and n if more than one.
func runsString(n int, each time.Duration) string {
	s := each.Round(time.Microsecond).String()
	if n > 1 {
		s = fmt.Sprintf("%d x %s", n, s)
	}
	return s
}

// printDictBench prints the size and time with the dictionary against without it, timed as how says.
func printDictBench(size, without int, timeRatio float64, how string) {
	fmt.Printf("Dictionary: %+.2f%% size, %.3fx time (%s)\n", float64(size-without)*100/float64(without), timeRatio, how)
}

func runBenchStream(quiet *bool, filename string, err error, bench *int, verify *bool, wr, plain *minlz.Writer, dec *minlz.Reader, cpu *int) error {
	if !*quiet {
		fmt.Print("Reading ", filename, "...")
	}

	// Input file.
	file, size, _ := openFile(filename, false)
	// A download may not declare its size, which is then -1.
	// ReadFrom grows a full buffer before the read that finds the end, so leave room for that read.
	var in bytes.Buffer
	in.Grow(int(max(size, 0)) + bytes.MinRead)
	_, err = in.ReadFrom(file)
	exitErr(err)
	file.Close()
	b := in.Bytes()
	var buf *bytes.Buffer
	// The sizes and the fastest times without and with the dictionary.
	var sizes [2]int
	best := [2]time.Duration{math.MaxInt64, math.MaxInt64}
	for i := 0; i < *bench; i++ {
		// Verify with this buffer...
		if *verify && buf == nil {
			buf = bytes.NewBuffer(make([]byte, 0, len(b)+(len(b)>>8)))
		}
		if i == 0 && false {
			if !*quiet {
				fmt.Print("\nPrewarm...")
			}
			start := time.Now()
			wr.Reset(io.Discard)
			for time.Since(start) < 3*time.Second {
				exitErr(wr.EncodeBuffer(b))
				exitErr(wr.Flush())
			}
			exitErr(wr.Close())
			if !*quiet {
				fmt.Printf("Done - %v", time.Since(start).Round(time.Millisecond))
			}
		}
		label := "\nCompressing..."
		if plain != nil {
			label = "\nCompressing with dictionary...   "
			// The same sink as with the dictionary, so both times include writing the output.
			n, elapsed := benchCompress(*quiet, "\nCompressing without dictionary...", plain, b, buf)
			sizes[0], best[0] = n, min(best[0], elapsed)
		}
		csize, elapsed := benchCompress(*quiet, label, wr, b, buf)
		sizes[1], best[1] = csize, min(best[1], elapsed)
		if *verify {
			runtime.GC()
			var speedIdx int
			if !*quiet {
				fmt.Print("\nDecompressing.")
				speedIdx = 14
			}
			allData := buf.Bytes()
			runs, elapsed := timeRuns(func() {
				dec.Reset(bytes.NewReader(allData))
				n, err := dec.DecodeConcurrent(io.Discard, *cpu)
				exitErr(err)
				if int(n) != len(b) {
					exitErr(fmt.Errorf("unexpected size, want %d, got %d", len(b), n))
				}
			})
			input := len(b)
			mbpersecConc := (float64(input) / 1e6) / (float64(elapsed) / (float64(time.Second)))
			if !*quiet {
				pct := float64(input) * 100 / float64(csize)
				ratio := float64(input) / float64(csize)
				str := fmt.Sprintf(" %d -> %d [%.02f%% 1:%.03f]; %s, %.01fMB/s", csize, input, pct, ratio, runsString(runs, elapsed), mbpersecConc)
				fmt.Print(str)
				speedIdx += strings.IndexByte(str, ';') + 1
			}

			if *cpu > 1 {
				type wrapper struct {
					io.Reader
				}
				runs, elapsed := timeRuns(func() {
					dec.Reset(bytes.NewReader(allData))
					n, err := io.Copy(io.Discard, wrapper{Reader: dec})
					exitErr(err)
					if int(n) != len(b) {
						exitErr(fmt.Errorf("unexpected size, want %d, got %d", len(b), n))
					}
				})
				mbpersecSingle := (float64(input) / 1e6) / (float64(elapsed) / (float64(time.Second)))
				if !*quiet {
					spacing := strings.Repeat(" ", speedIdx-13)
					fmt.Printf("\n%s - 1 thread ; %s, %.01fMB/s (%.1fx)", spacing, runsString(runs, elapsed), mbpersecSingle, mbpersecConc/mbpersecSingle)
				}
				dec.Reset(nil)
			}

		}
	}
	if !*quiet {
		fmt.Println("")
		if plain != nil {
			printDictBench(sizes[1], sizes[0], float64(best[1])/float64(best[0]), "fastest of each")
		}
	}
	wr.Close()
	return err
}

func runBenchBlock(quiet *bool, filename string, err error, bench *int, level int, cpu *int, verify *bool, wr *minlz.Writer, dict *minlz.Dict, eo []minlz.EncodeOption) error {
	if !*quiet {
		fmt.Print("Reading ", filename, "...")
	}
	// Input file.
	file, _, _ := openFile(filename, false)
	b := readBlock(file, level, dict)
	file.Close()

	type benchEnc struct {
		label string
		enc   func(dst, src []byte, level int) ([]byte, error)
	}
	plain := func(dst, src []byte, level int) ([]byte, error) { return minlz.EncodeOpt(dst, src, level, eo...) }
	encs, decode := []benchEnc{{"", plain}}, minlz.Decode
	if dict != nil {
		withDict := func(dst, src []byte, level int) ([]byte, error) { return dict.Encode(dst, src, level, eo...) }
		encs, decode = []benchEnc{{" without dictionary", plain}, {" with dictionary", withDict}}, dict.Decode
	}
	mel := minlz.MaxEncodedLen(len(b))
	compressed := make([]byte, mel)
	var singleSpeed float64
	// The sizes and single thread times per encode of encs.
	sizes, times := make([]int, len(encs)), make([]float64, len(encs))
	for e, enc := range encs {
		if !*quiet {
			fmt.Printf("\n\nCompressing block%s (1 thread)...\n", enc.label)
		}
		runtime.GC()

		start := time.Now()
		end := time.Now().Add(time.Duration(*bench) * benchUnit)
		lastUpdate := start
		var n int
		// The last run prints too, as the window can end before the interval.
		for done := false; !done; {
			compressed, err = enc.enc(compressed, b, level)
			exitErr(err)

			n++
			done = !time.Now().Before(end)
			if !*quiet && (done || time.Since(lastUpdate) > benchUnit/6) {
				input := float64(len(b)) * float64(n)
				output := float64(len(compressed)) * float64(n)
				elapsed := time.Since(start)
				singleSpeed = (input / 1e6) / (float64(elapsed) / (float64(time.Second)))
				pct := output * 100 / input
				ratio := input / output
				ms := elapsed.Round(time.Millisecond)
				fmt.Printf(" * %d -> %d bytes [%.02f%% %.03f:1]; %v, %.01fMB/s           \r", len(b), len(compressed), pct, ratio, ms, singleSpeed)
				lastUpdate = time.Now()
			}
		}
		sizes[e], times[e] = len(compressed), time.Since(start).Seconds()/float64(n)
		runtime.GC()
		if *cpu > 1 {
			if !*quiet {
				fmt.Printf("\n\nCompressing block%s (%d threads)...\n", enc.label, *cpu)
			}
			var n atomic.Int64
			var wg sync.WaitGroup
			dsts := make([]byte, *cpu*mel)
			start := time.Now()
			end := time.Now().Add(time.Duration(*bench) * benchUnit)
			wg.Add(*cpu)
			for i := 0; i < *cpu; i++ {
				go func(i int) {
					compressed := dsts[i*mel : i*mel+mel : i*mel+mel]
					var err error
					defer wg.Done()
					for first := true; first || time.Now().Before(end); first = false {
						compressed, err = enc.enc(compressed, b, level)
						exitErr(err)
						n.Add(1)
					}
				}(i)
			}
			for !*quiet && time.Now().Before(end) {
				input := float64(len(b)) * float64(n.Load())
				output := float64(len(compressed)) * float64(n.Load())
				elapsed := time.Since(start)
				mbpersec := (input / 1e6) / (float64(elapsed) / (float64(time.Second)))
				scale := mbpersec / singleSpeed
				pct := output * 100 / input
				ratio := input / output
				ms := elapsed.Round(time.Millisecond)
				fmt.Printf(" * %d -> %d bytes [%.02f%% %.03f:1]; %v, %.01fMB/s (%.1fx)          \r", len(b), len(compressed), pct, ratio, ms, mbpersec, scale)
				time.Sleep(benchUnit / 6)
			}
			wg.Wait()
			runtime.GC()
		}
	}
	if *verify {
		compressed, err := encs[len(encs)-1].enc(nil, b, level)
		exitErr(err)
		if !*quiet {
			fmt.Print("\n\nDecompressing block (1 thread)...\n")
		}
		start := time.Now()
		end := time.Now().Add(time.Duration(*bench) * benchUnit)
		lastUpdate := start
		decomp := make([]byte, 0, len(b))
		n := 0
		for done := false; !done; {
			decomp, err = decode(decomp, compressed)
			exitErr(err)
			if len(decomp) != len(b) {
				exitErr(fmt.Errorf("unexpected size, want %d, got %d", len(b), len(decomp)))
			}
			n++
			done = !time.Now().Before(end)
			if !*quiet && (done || time.Since(lastUpdate) > benchUnit/6) {
				input := float64(len(b)) * float64(n)
				output := float64(len(compressed)) * float64(n)
				elapsed := time.Since(start)
				singleSpeed = (input / 1e6) / (float64(elapsed) / (float64(time.Second)))
				pct := input * 100 / output
				ratio := input / output
				ms := elapsed.Round(time.Millisecond)
				fmt.Printf(" * %d -> %d bytes [%.02f%% 1:%.03f]; %v, %.01fMB/s               \r", len(compressed), len(decomp), pct, ratio, ms, singleSpeed)
				lastUpdate = time.Now()
			}
		}
		// Blocks have no checksum; compared once the timing is done.
		if !bytes.Equal(decomp, b) {
			exitErr(errors.New("decoded content mismatch"))
		}
		if *cpu > 1 {
			if !*quiet {
				fmt.Printf("\n\nDecompressing block (%d threads)...\n", *cpu)
			}
			dsts := make([]byte, 0, *cpu*len(b))

			var n atomic.Int64
			var wg sync.WaitGroup
			start := time.Now()
			end := time.Now().Add(time.Duration(*bench) * benchUnit)
			wg.Add(*cpu)
			for i := 0; i < *cpu; i++ {
				go func(i int) {
					decomp := dsts[i*len(b) : i*len(b)+len(b) : i*len(b)+len(b)]
					var err error
					defer wg.Done()
					for first := true; first || time.Now().Before(end); first = false {
						decomp, err = decode(decomp, compressed)
						exitErr(err)
						if len(decomp) != len(b) {
							exitErr(fmt.Errorf("unexpected size, want %d, got %d", len(b), len(decomp)))
						}
						n.Add(1)
					}
				}(i)
			}
			for !*quiet && time.Now().Before(end) {
				input := float64(len(b)) * float64(n.Load())
				output := float64(len(compressed)) * float64(n.Load())
				elapsed := time.Since(start)
				mbpersec := (input / 1e6) / (float64(elapsed) / (float64(time.Second)))
				scale := mbpersec / singleSpeed
				pct := input * 100 / output
				ratio := input / output
				ms := elapsed.Round(time.Millisecond)
				fmt.Printf(" * %d -> %d bytes [%.02f%% 1:%.03f]; %v, %.01fMB/s (%.1fx)          \r", len(b), len(compressed), pct, ratio, ms, mbpersec, scale)
				time.Sleep(benchUnit / 6)
			}
			wg.Wait()
			runtime.GC()
		}
	}
	if !*quiet {
		fmt.Println("")
		if dict != nil {
			printDictBench(sizes[1], sizes[0], times[1]/times[0], "1 thread")
		}
	}
	wr.Close()
	return err
}

func verifyTo(w io.Writer, verify, quiet bool, cpu int, dict *minlz.Dict) (io.Writer, func() error) {
	if !verify {
		return w, func() error {
			return nil
		}
	}
	pr, pw := io.Pipe()
	writer := io.MultiWriter(w, pw)
	var wg sync.WaitGroup
	var err error
	wg.Go(func() {
		var opts []minlz.ReaderOption
		if dict != nil {
			opts = append(opts, minlz.ReaderDicts(dict))
		}
		r := minlz.NewReader(pr, opts...)
		_, err = r.DecodeConcurrent(io.Discard, cpu)
		pr.CloseWithError(fmt.Errorf("verify: %w", err))
	})
	return writer, func() error {
		pw.Close()
		wg.Wait()
		if err == nil {
			if !quiet {
				fmt.Print("... Verified ok.")
			}
		}
		return err
	}
}
