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
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"os"
	"runtime/debug"
	"runtime/pprof"
	"runtime/trace"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/minio/minlz/cmd/internal/shttp"
	"github.com/minio/minlz/internal/cpu"
)

var (
	version = "[dev]"
	date    = "[unknown]"
)

const (
	minlzExt        = ".mz"
	s2Ext           = ".s2"
	snappyExt       = ".sz" // https://github.com/google/snappy/blob/main/framing_format.txt#L34
	minlzBlockExt   = ".mzb"
	minlzSidecarExt = ".mzs" // sidecar search-index stream
	minlzDictExt    = ".mzd"
)

var debugErrs bool

// outputs are removed by exitErr, so a failed run leaves no partial output.
var outputs []*os.File

// dictFiles are the dictionary files that loadDict read, which outputs must not overwrite:
// streams that only name a dictionary need its file.
var dictFiles []string

func main() {
	var cpuprofile, memprofile, traceprofile string
	avx2, avx512, neon := cpu.AVX2, cpu.AVX512, cpu.NEON
	if true {
		flag.StringVar(&cpuprofile, "cpuprof", "", "write cpu profile to file")
		flag.StringVar(&memprofile, "memprof", "", "write mem profile to file")
		flag.StringVar(&traceprofile, "traceprof", "", "write trace profile to file")
		flag.Bool("help", false, "print usage")
		flag.BoolVar(&debugErrs, "debug", false, "trace errors")
		flag.BoolVar(&cpu.AVX2, "avx2", cpu.AVX2, "use AVX2")
		flag.BoolVar(&cpu.AVX512, "avx512", cpu.AVX512, "use AVX-512")
		flag.BoolVar(&cpu.NEON, "neon", cpu.NEON, "use NEON")
	}
	flag.Usage = func() {
		w := flag.CommandLine.Output()
		fmt.Fprintf(w, "MinLZ compression tool v%v built at %v, (c) 2025-2026 MinIO Inc.\n", version, date)
		fmt.Fprint(w, "Released under Apache 2.0 License. Homepage: https://github.com/minio/minlz\n\n")
		fmt.Fprintf(w, "Usage:\nCompress:     %s c [options] <input>\n", os.Args[0])
		fmt.Fprintf(w, "Decompress:   %s d [options] <input>\n", os.Args[0])
		fmt.Fprintf(w, " (cat)    :   %s cat [options] <input>\n", os.Args[0])
		fmt.Fprintf(w, " (tail)   :   %s tail [options] <input>\n", os.Args[0])
		fmt.Fprintf(w, "Search:       %s search [options] <pattern> <input>\n", os.Args[0])
		fmt.Fprintf(w, "Sidecar:      %s sidecar build|extract [options] <input>\n", os.Args[0])
		fmt.Fprintf(w, "Dictionary:   %s dict build|convert|info|comment|extract [options] <input...>\n", os.Args[0])
		fmt.Fprintf(w, "Stats:        %s stats [options] <input...>\n", os.Args[0])
		fmt.Fprintf(w, "Tune:         %s tune [options] <input...>\n\n", os.Args[0])
		fmt.Fprintf(w, "Without options 'c' and 'd' can be omitted. Extension decides if decompressing.\n")
		fmt.Fprintf(w, "Compress file:    %s file.txt\n", os.Args[0])
		fmt.Fprintf(w, "Compress stdin:   %s -\n", os.Args[0])
		fmt.Fprintf(w, "Decompress file:  %s file.txt.mz\n", os.Args[0])
		fmt.Fprintf(w, "Decompress stdin: %s d -\n", os.Args[0])
		// Don't print flags.
	}
	flag.Parse()
	// The flags may only turn features off, and AVX-512 needs AVX2.
	cpu.AVX2 = cpu.AVX2 && avx2
	cpu.AVX512 = cpu.AVX512 && avx512 && cpu.AVX2
	cpu.NEON = cpu.NEON && neon

	if cpuprofile != "" {
		f, err := os.Create(cpuprofile)
		if err != nil {
			log.Fatal(err)
		}
		defer f.Close()
		pprof.StartCPUProfile(f)
		defer pprof.StopCPUProfile()
	}
	if memprofile != "" {
		f, err := os.Create(memprofile)
		if err != nil {
			log.Fatal(err)
		}
		defer f.Close()
		defer pprof.WriteHeapProfile(f)
	}
	if traceprofile != "" {
		f, err := os.Create(traceprofile)
		if err != nil {
			log.Fatal(err)
		}
		defer f.Close()
		err = trace.Start(f)
		if err != nil {
			log.Fatal(err)
		}
		defer trace.Stop()
	}

	switch flag.Arg(0) {
	case "c", "compress":
		mainCompress(flag.Args()[1:])
	case "d", "decompress", "tail", "cat":
		mainDecompress(flag.Args()[1:], flag.Arg(0) == "cat", flag.Arg(0) == "tail")
	case "s", "search", "find":
		mainSearch(flag.Args()[1:])
	case "stats":
		mainStats(flag.Args()[1:])
	case "sidecar":
		mainSidecar(flag.Args()[1:])
	case "dict":
		mainDict(flag.Args()[1:])
	case "tune":
		mainTune(flag.Args()[1:])
	default:
		if len(flag.Args()) > 0 {
			cmp := strings.ToLower(flag.Arg(0))
			for _, ext := range autoDecompressExt {
				if strings.HasSuffix(cmp, ext) {
					mainDecompress(flag.Args(), false, false)
					return
				}
			}
			mainCompress(flag.Args())
		} else {
			flag.Usage()
			os.Exit(1)
		}
	}
}

var autoDecompressExt = []string{
	minlzBlockExt,
	minlzExt,
	s2Ext,
	snappyExt,
	".snappy",
}

func exitErr(err error) {
	if err != nil {
		if debugErrs {
			debug.PrintStack()
		}
		fmt.Fprintln(os.Stderr, "\nERROR:", err.Error())
		for _, f := range outputs {
			f.Close()
			os.Remove(f.Name())
		}
		os.Exit(2)
	}
}

// createOutput creates name for writing. Only the permission bits of mode are
// used, so set-ID and sticky bits of an input aren't copied. With safe it fails
// if anything exists at name, even a dangling symlink. Only a regular file is
// removed on failure, never a device or symlink given as output. It refuses
// the files of dictFiles.
func createOutput(name string, mode os.FileMode, safe bool) *os.File {
	refuseInput(dictFiles, name)
	flags := os.O_CREATE | os.O_WRONLY | os.O_TRUNC
	if safe {
		flags |= os.O_EXCL
	}
	f, err := os.OpenFile(name, flags, mode.Perm())
	exitErr(err)
	if st, err := os.Lstat(name); err == nil && st.Mode().IsRegular() {
		outputs = append(outputs, f)
	}
	return f
}

// refuseStdin exits if name is the file stdin reads from, since creating the
// output would truncate it before it is read. Devices such as /dev/null can be both.
func refuseStdin(name string) {
	so, err := os.Stat(name)
	if err != nil || !so.Mode().IsRegular() {
		return
	}
	if si, err := os.Stdin.Stat(); err == nil && os.SameFile(si, so) {
		exitErr(fmt.Errorf("output %q would overwrite the input (stdin)", name))
	}
}

// closeOutput flushes bw and closes f when set. Callers sync when the input is
// about to be replaced or removed, since the output is then the only copy.
// Pipes and devices keep no copy and fail fsync, so only regular files are synced.
func closeOutput(bw *bufio.Writer, f *os.File, sync bool) {
	if bw != nil {
		exitErr(bw.Flush())
	}
	if f == nil {
		return
	}
	if sync {
		if st, err := f.Stat(); err == nil && st.Mode().IsRegular() {
			exitErr(f.Sync())
		}
	}
	exitErr(f.Close())
}

func isHTTP(name string) bool {
	return strings.HasPrefix(name, "http://") || strings.HasPrefix(name, "https://")
}

type shttpLogger struct{}

func (s shttpLogger) Infof(format string, args ...any) {
	if debugErrs {
		log.Printf(format, args...)
	}
}

func (s shttpLogger) Debugf(format string, args ...any) {
	if debugErrs {
		log.Printf("DEBUG: "+format, args...)
	}
}

func openFile(name string, seek bool) (rc io.ReadCloser, size int64, mode os.FileMode) {
	if isHTTP(name) {
		if seek {
			seeker := shttp.New(name)
			seeker.Logger = shttpLogger{}
			sz, err := seeker.Size()
			exitErr(err)
			return seeker, sz, os.ModePerm
		}
		resp, err := http.Get(name)
		exitErr(err)
		if resp.StatusCode != http.StatusOK {
			exitErr(fmt.Errorf("unexpected response status code %v, want OK", resp.Status))
		}
		return resp.Body, resp.ContentLength, os.ModePerm
	}
	file, err := os.Open(name)
	exitErr(err)
	st, err := file.Stat()
	exitErr(err)
	return file, st.Size(), st.Mode()
}

func cleanFileName(s string) string {
	if isHTTP(s) {
		s = strings.TrimPrefix(s, "http://")
		s = strings.TrimPrefix(s, "https://")
		s = strings.Map(func(r rune) rune {
			switch r {
			case '\\', '/', '*', '?', ':', '|', '<', '>', '~':
				return '_'
			}
			if r < 20 {
				return '_'
			}
			return r
		}, s)
	}
	return s
}

type rCounter struct {
	n  int64
	in io.Reader
}

func (w *rCounter) Read(p []byte) (n int, err error) {
	n, err = w.in.Read(p)
	w.n += int64(n)
	return n, err
}

func (w *rCounter) BytesRead() int64 {
	return w.n
}

func (w *rCounter) Close() (err error) {
	return nil
}

type rCountSeeker struct {
	n  int64
	in io.ReadSeeker
}

func (w *rCountSeeker) Read(p []byte) (n int, err error) {
	n, err = w.in.Read(p)
	w.n += int64(n)
	return n, err
}

func (w *rCountSeeker) Seek(offset int64, whence int) (int64, error) {
	return w.in.Seek(offset, whence)
}

func (w *rCountSeeker) BytesRead() int64 {
	return w.n
}

type wCounter struct {
	n   int
	out io.Writer
}

func (w *wCounter) Write(p []byte) (n int, err error) {
	n, err = w.out.Write(p)
	w.n += n
	return n, err
}

// toSize converts a size indication to bytes.
func toSize(size string) (int64, error) {
	if len(size) == 0 {
		return 0, nil
	}
	size = strings.ToUpper(strings.TrimSpace(size))
	firstLetter := strings.IndexFunc(size, unicode.IsLetter)
	if firstLetter == -1 {
		firstLetter = len(size)
	}

	bytesString, multiple := size[:firstLetter], size[firstLetter:]
	sz, err := strconv.ParseInt(bytesString, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("unable to parse size: %v", err)
	}

	if sz < 0 {
		return 0, errors.New("negative size given")
	}
	var shift uint
	switch multiple {
	case "T", "TB", "TIB":
		shift = 40
	case "G", "GB", "GIB":
		shift = 30
	case "M", "MB", "MIB":
		shift = 20
	case "K", "KB", "KIB":
		shift = 10
	case "B", "":
	default:
		return 0, fmt.Errorf("unknown size suffix: %v", multiple)
	}
	if sz > math.MaxInt64>>shift {
		return 0, fmt.Errorf("size %s is too large", size)
	}
	return sz << shift, nil
}

// prefixesEscUsage documents -search.prefixes.esc.
const prefixesEscUsage = "Comma-separated prefix bytes, added to -search.prefixes: decimal (10) or hex (0x0a) values, " +
	"names (nul, tab, nl, lf, cr, space, quote, apos, comma, backslash), single characters " +
	"(a multi-byte UTF-8 character adds all its bytes), and ranges of single bytes (0x80-0xbf, a-z). " +
	"Example: 'space,quote,:,{,nl'"

var prefixNames = map[string]byte{
	"nul": 0, "tab": '\t', "nl": '\n', "lf": '\n', "cr": '\r', "space": ' ',
	"quote": '"', "apos": '\'', "comma": ',', "backslash": '\\',
}

// searchPrefixBytes returns the bytes of -search.prefixes (literal) and
// -search.prefixes.esc (see prefixesEscUsage), sorted and without duplicates,
// so up to 8 distinct bytes get a byte-prefix table however often they repeat.
func searchPrefixBytes(literal, esc string) ([]byte, error) {
	var set [256]bool
	for _, b := range []byte(literal) {
		set[b] = true
	}
	if esc != "" {
		for item := range strings.SplitSeq(esc, ",") {
			item = strings.TrimSpace(item)
			var lo, hi []byte
			var err error
			if l, h, ok := strings.Cut(item, "-"); ok && item != "-" {
				lo, err = prefixEscValue(l)
				if err == nil {
					hi, err = prefixEscValue(h)
				}
				if err == nil && (len(lo) != 1 || len(hi) != 1 || lo[0] > hi[0]) {
					err = errors.New("range ends must be single bytes in ascending order")
				}
				if err == nil {
					for b := int(lo[0]); b <= int(hi[0]); b++ {
						set[b] = true
					}
				}
			} else if lo, err = prefixEscValue(item); err == nil {
				for _, b := range lo {
					set[b] = true
				}
			}
			if err != nil {
				return nil, fmt.Errorf("-search.prefixes.esc %q: %w", item, err)
			}
		}
	}
	var out []byte
	for b, ok := range set {
		if ok {
			out = append(out, byte(b))
		}
	}
	return out, nil
}

// prefixEscValue returns the bytes of one -search.prefixes.esc value: a number
// (digits are byte values, not characters), a name or a single character.
func prefixEscValue(s string) ([]byte, error) {
	if b, ok := prefixNames[strings.ToLower(s)]; ok {
		return []byte{b}, nil
	}
	if s != "" && s[0] >= '0' && s[0] <= '9' {
		var v uint64
		var err error
		if h, ok := strings.CutPrefix(strings.ToLower(s), "0x"); ok {
			v, err = strconv.ParseUint(h, 16, 8)
		} else {
			v, err = strconv.ParseUint(s, 10, 8)
		}
		if err != nil {
			return nil, errors.New("not a byte value (0-255 or 0x00-0xff)")
		}
		return []byte{byte(v)}, nil
	}
	if utf8.RuneCountInString(s) != 1 {
		return nil, errors.New("not a number, name or single character")
	}
	return []byte(s), nil
}
