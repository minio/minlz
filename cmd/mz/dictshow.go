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
	"bufio"
	"bytes"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/minio/minlz/internal/reference"
)

// dictShow is what mz dict info -show shows of dictionaries, and where -save saves their parts.
type dictShow struct {
	content, phrases, tables bool
	hex                      bool
	lines                    int         // the most lines of content and phrases, 0 for all
	save                     string      // the directory to save the parts in, or none
	safe                     bool        // saving doesn't overwrite files
	mode                     os.FileMode // of the dictionary, as saved parts hold its bytes
	inputs                   []string    // the files of the dictionaries, which saving doesn't overwrite or remove
}

// parseDictShow returns the parts of the comma-separated list of -show.
func parseDictShow(list string) (s dictShow, err error) {
	for part := range strings.SplitSeq(list, ",") {
		switch strings.TrimSpace(part) {
		case "":
		case "content":
			s.content = true
		case "phrases":
			s.phrases = true
		case "tables":
			s.tables = true
		case "all":
			s.content, s.phrases, s.tables = true, true, true
		default:
			return s, fmt.Errorf("unknown -show part %q: must be content, phrases, tables or all", part)
		}
	}
	return s, nil
}

// some reports whether s shows or saves parts.
func (s dictShow) some() bool {
	return s.content || s.phrases || s.tables || s.save != ""
}

// run writes the parts of the dictionary b to w, and saves them and its summary sum.
func (s dictShow) run(w io.Writer, b []byte, sum string) error {
	d, err := reference.ParseDict(b)
	if err != nil {
		return err
	}
	content, entries, tables := d.Content(), d.Entries(), d.Tables()
	hasTables := slices.ContainsFunc(tables[:], func(t []reference.DictTable) bool { return t != nil })
	bw := bufio.NewWriter(w)
	if s.content && len(content) > 0 {
		s.showContent(bw, content, d.RepeatPosition())
	}
	if s.phrases && len(entries) > 0 {
		fmt.Fprintln(bw, "\n  Phrase book, phrases in their order:")
		fmt.Fprintf(bw, "    %6s %6s  %s\n", "Phrase", "Length", "Text")
		n := s.limit(len(entries))
		for i, e := range entries[:n] {
			fmt.Fprintf(bw, "    %6d %6d  %s\n", i, len(e), strconv.Quote(string(e)))
		}
		if n < len(entries) {
			fmt.Fprintf(bw, "    ... %s\n", plural(len(entries)-n, "more phrase", "more phrases"))
		}
	}
	if s.tables && hasTables {
		fmt.Fprintln(bw)
		writeTables(bw, tables)
	}
	if err := bw.Flush(); err != nil || s.save == "" {
		return err
	}

	// The parts as files, named by the ID, as mz names dictionaries.
	name := filepath.Join(s.save, dictIDString(d.ID()))
	s.saveFile(name+".txt", []byte(sum))
	if len(content) > 0 {
		s.saveFile(name+".content", content)
	}
	if len(entries) > 0 {
		var p []byte
		for _, e := range entries {
			p = append(strconv.AppendQuote(p, string(e)), '\n')
		}
		s.saveFile(name+".phrases.txt", p)
	}
	if hasTables {
		var t bytes.Buffer
		writeTables(&t, tables)
		s.saveFile(name+".tables.txt", t.Bytes())
	}
	switch c := d.Comment(); {
	case c != "":
		s.saveFile(name+".comment.txt", []byte(c))
	case !s.safe:
		// A comment saved before for the same ID would contradict the summary.
		refuseInput(s.inputs, name+".comment.txt")
		// os.Remove would remove an empty directory.
		if st, err := os.Lstat(name + ".comment.txt"); err == nil && st.IsDir() {
			return fmt.Errorf("remove %s: is a directory", name+".comment.txt")
		}
		if err := os.Remove(name + ".comment.txt"); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return nil
}

// saveFile writes b to the file name, which with s.safe must not exist.
func (s dictShow) saveFile(name string, b []byte) {
	refuseInput(s.inputs, name)
	writeDictFile(name, s.safe, s.mode, b)
}

// writeTables writes the dictionary tables of each stream, in their order.
func writeTables(w io.Writer, tables [5][]reference.DictTable) {
	fmt.Fprintln(w, "  Tables, values by the bits of their codes:")
	for k, ts := range tables {
		for i, t := range ts {
			showTable(w, k, i, t)
		}
	}
}

// limit returns how many of n lines to show.
func (s dictShow) limit(n int) int {
	if s.lines > 0 {
		return min(n, s.lines)
	}
	return n
}

// plural returns n and the noun one, or many for other numbers than 1.
func plural(n int, one, many string) string {
	if n == 1 {
		return "1 " + one
	}
	return strconv.Itoa(n) + " " + many
}

// showContent writes the content c, as text or a hex dump, and marks the repeat position.
func (s dictShow) showContent(w io.Writer, c []byte, repeat int) {
	width := 64
	if s.hex {
		width = 16
		fmt.Fprintln(w, "\n  Content:")
	} else {
		fmt.Fprintln(w, "\n  Content, 64 bytes per line:")
	}
	lines := (len(c) + width - 1) / width
	n := s.limit(lines)
	for off := 0; off < n*width; off += width {
		line := c[off:min(off+width, len(c))]
		var text string
		var col func(i int) int // the column of byte i of the line
		if s.hex {
			text = fmt.Sprintf("%08x%s", off, strings.TrimSuffix(hex.Dump(line), "\n")[8:])
			col = func(i int) int { return 10 + 3*i + i/8 }
		} else {
			// Each byte gets its own escape, so a byte's column is the length of the text before it, also within
			// a character, where a terminal would show a character in fewer columns than its bytes.
			var esc []byte
			cols := make([]int, len(line))
			for i, b := range line {
				cols[i] = 9 + len(esc)
				q := strconv.Quote(string([]byte{b}))
				esc = append(esc, q[1:len(q)-1]...)
			}
			text = fmt.Sprintf("%6d  \"%s\"", off, esc)
			col = func(i int) int { return cols[i] }
		}
		fmt.Fprintf(w, "    %s\n", text)
		if i := repeat - off; i >= 0 && i < len(line) {
			fmt.Fprintf(w, "    %*s^ repeat position %d\n", col(i), "", repeat)
		}
	}
	if n < lines {
		fmt.Fprintf(w, "    ... %s\n", plural(lines-n, "more line", "more lines"))
	}
}

// dictTableModes are the names of the modes of dictionary tables.
var dictTableModes = [...]string{2: "code lengths", 3: "class lengths", 4: "delta class lengths"}

// showTable writes table i of stream k of the dictionary tables: the values of each code length,
// or with few values, the length of each.
func showTable(w io.Writer, k, i int, t reference.DictTable) {
	// Literals show as characters, but in the delta layout, which codes their differences.
	value := strconv.Itoa
	if k == tableStreams-1 && t.Mode != 4 {
		value = func(v int) string {
			if v >= ' ' && v <= '~' {
				return strconv.QuoteRune(rune(v))
			}
			return fmt.Sprintf("0x%02x", v)
		}
	}
	var coded int
	for _, l := range t.Lens {
		if l > 0 {
			coded++
		}
	}
	fmt.Fprintf(w, "    %s %d: %s, %s\n", tableStreamName(k), i, dictTableModes[t.Mode], plural(coded, "value", "values"))
	if coded <= 16 {
		var pairs []string
		for v, l := range t.Lens {
			if l > 0 {
				pairs = append(pairs, value(v)+":"+strconv.Itoa(int(l)))
			}
		}
		fmt.Fprintf(w, "      %s\n", strings.Join(pairs, " "))
		return
	}
	for l := uint8(1); l <= 15; l++ {
		var ranges []string
		n := 0
		for v := 0; v < len(t.Lens); v++ {
			if t.Lens[v] != l {
				continue
			}
			hi := v
			for hi+1 < len(t.Lens) && t.Lens[hi+1] == l {
				hi++
			}
			r := value(v)
			if hi > v {
				r += "-" + value(hi)
			}
			ranges, n, v = append(ranges, r), n+hi-v+1, hi
		}
		if ranges == nil {
			continue
		}
		// Lines wrap at about 100 columns, after the bits and the number of values.
		head := fmt.Sprintf("      %2d bits, %s: ", l, plural(n, "value", "values"))
		line := head
		for j, r := range ranges {
			if j > 0 {
				if len(line)+len(r) > 98 {
					fmt.Fprintln(w, line+",")
					line = strings.Repeat(" ", len(head))
				} else {
					line += ", "
				}
			}
			line += r
		}
		fmt.Fprintln(w, line)
	}
}
