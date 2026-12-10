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
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/minio/minlz"
)

// TestDictInfoShow checks the parts that mz dict info -show shows, and -save saves: the content with its
// repeat position, the phrase book and the dictionary tables.
func TestDictInfoShow(t *testing.T) {
	// Code lengths of the tokens, of 2 literal lengths, and of the literals, ' ' shortest,
	// then delta class lengths of the literals that give each value 8 bits: 8, 7, ..., 1 for the classes
	// of 1, 2, 4, ..., 128 values, and 8 for the class of 128.
	tok, ll, lit := testTokenLens(), [256]uint8{1: 1, 2: 1}, [256]uint8{}
	for v := range lit {
		switch {
		case v == ' ':
			lit[v] = 2
		case v >= 'a' && v <= 'p':
			lit[v] = 6
		case v <= 0x10:
			lit[v] = 8
		default:
			lit[v] = 9
		}
	}
	tables := slices.Concat([]byte{1, 1, 0, 0, 2, 2}, nibbles(tok[:200]), []byte{2}, nibbles(ll[:34]), []byte{2}, nibbles(lit[:]),
		[]byte{4, 0x78, 0x56, 0x34, 0x12, 0x08})
	content := "abcdefghijklmnopqrstuvwxyz0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ+/" + "say \"hi\"\n\x00\xff\xc3\xa9 end"
	entries := []string{"", "ab", "q\"uote", "line\n", "\xff"}
	d := testStatsDict(t, 68, tables, entries, content)
	plain, err := minlz.NewDict([]byte(content), -1)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	testWriteFiles(t, dir, map[string][]byte{"d.mzd": d.Bytes(), "c.mzd": plain.Bytes(), "parts/x": nil})

	summary := fmt.Sprintf("d.mzd:\n  ID:           %s\n  Size:         %d bytes\n  Content:      81 bytes\n  Repeat:       68\n"+
		"  Tables:       1 tokens, 1 literal lengths, 0 offset symbols, 0 escapes, 2 literals\n"+
		"  Phrase book:  5 phrases, 14 bytes\n  Comment:      none\n  Valid:        yes\n", dictIDString(d.ID()), len(d.Bytes()))
	contentLines := []string{
		"",
		"  Content, 64 bytes per line:",
		`         0  "abcdefghijklmnopqrstuvwxyz0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ+/"`,
		`        64  "say \"hi\"\n\x00\xff\xc3\xa9 end"`,
		`                 ^ repeat position 68`,
	}
	phraseLines := []string{
		"",
		"  Phrase book, phrases in their order:",
		"    Phrase Length  Text",
		`         0      0  ""`,
		`         1      2  "ab"`,
		`         2      6  "q\"uote"`,
		`         3      5  "line\n"`,
		`         4      1  "\xff"`,
	}
	tableLines := []string{
		"",
		"  Tables, values by the bits of their codes:",
		"    tokens 0: code lengths, 168 values",
		"       7 bits, 88 values: 0-87",
		"       8 bits, 80 values: 88-136, 138, 140, 142, 144, 146, 148, 150, 152, 154, 156, 158, 160, 162,",
		"                          164, 166, 168, 170, 172, 174, 176, 178, 180, 182, 184, 186, 188, 190, 192,",
		"                          194, 196, 198",
		"    literal lengths 0: code lengths, 2 values",
		"      1:1 2:1",
		"    literals 0: code lengths, 256 values",
		"       2 bits, 1 value: ' '",
		"       6 bits, 16 values: 'a'-'p'",
		"       8 bits, 17 values: 0x00-0x10",
		"       9 bits, 222 values: 0x11-0x1f, '!'-'`', 'q'-0xff",
		"    literals 1: delta class lengths, 256 values",
		"       8 bits, 256 values: 0-255",
	}
	lines := func(l ...[]string) string { return strings.Join(slices.Concat(l...), "\n") + "\n" }
	for _, tc := range []struct {
		args []string
		want string
	}{
		{nil, summary},
		{[]string{"-show", "all"}, summary + lines(contentLines, phraseLines, tableLines)},
		{[]string{"-show", "tables,content"}, summary + lines(contentLines, tableLines)},
		{[]string{"-show", "phrases", "-n", "2"}, summary + lines(phraseLines[:5], []string{"    ... 3 more phrases"})},
		{[]string{"-show", "content", "-n", "1"}, summary + lines(contentLines[:3], []string{"    ... 1 more line"})},
		{[]string{"-show", "content", "-hex"}, summary + lines([]string{
			"",
			"  Content:",
			"    00000000  61 62 63 64 65 66 67 68  69 6a 6b 6c 6d 6e 6f 70  |abcdefghijklmnop|",
			"    00000010  71 72 73 74 75 76 77 78  79 7a 30 31 32 33 34 35  |qrstuvwxyz012345|",
			"    00000020  36 37 38 39 41 42 43 44  45 46 47 48 49 4a 4b 4c  |6789ABCDEFGHIJKL|",
			"    00000030  4d 4e 4f 50 51 52 53 54  55 56 57 58 59 5a 2b 2f  |MNOPQRSTUVWXYZ+/|",
			`    00000040  73 61 79 20 22 68 69 22  0a 00 ff c3 a9 20 65 6e  |say "hi"..... en|`,
			"                          ^ repeat position 68",
			"    00000050  64                                                |d|",
		})},
		// Saving shows only the summary.
		{[]string{"-save", "parts"}, summary},
	} {
		// The dictionary is in the current directory, so its name in the output is the same on all systems.
		if out := mzOK(t, dir, append(append([]string{"dict", "info"}, tc.args...), "d.mzd")...); string(out) != tc.want {
			t.Errorf("%v:\n%s\nwant:\n%s", tc.args, out, tc.want)
		}
	}
	mzFail(t, dir, `unknown -show part "phrase"`, "dict", "info", "-show", "phrase", "d.mzd")
	// The marker points at the escape of its byte, after a character of several bytes, and within one.
	for repeat, spaces := range map[int]int{1: 13, 2: 17} {
		var buf bytes.Buffer
		dictShow{}.showContent(&buf, []byte("éX"), repeat)
		want := fmt.Sprintf("\n  Content, 64 bytes per line:\n         0  %s\n    %s^ repeat position %d\n", `"\xc3\xa9X"`, strings.Repeat(" ", spaces), repeat)
		if buf.String() != want {
			t.Errorf("repeat %d:\n%s\nwant:\n%s", repeat, buf.String(), want)
		}
	}

	// The files of the parts, named by the ID.
	id := filepath.Join("parts", dictIDString(d.ID()))
	testFileIs(t, dir, id+".txt", []byte(summary))
	testFileIs(t, dir, id+".content", []byte(content))
	testFileIs(t, dir, id+".phrases.txt", []byte(`""`+"\n"+`"ab"`+"\n"+`"q\"uote"`+"\n"+`"line\n"`+"\n"+`"\xff"`+"\n"))
	testFileIs(t, dir, id+".tables.txt", []byte(lines(tableLines[1:])))
	// The entries read back, and the content makes the dictionary of that content alone.
	p, err := os.ReadFile(filepath.Join(dir, id+".phrases.txt"))
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for line := range strings.Lines(string(p)) {
		e, err := strconv.Unquote(strings.TrimSuffix(line, "\n"))
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, e)
	}
	if !slices.Equal(got, entries) {
		t.Errorf("entries %q, want %q", got, entries)
	}
	mzOK(t, dir, "dict", "convert", "-q", "-from", "raw", "-o", "back.mzd", id+".content")
	if back := testDictFile(t, dir, "back.mzd"); !bytes.Equal(testBare(t, back), plain.Bytes()) {
		t.Error("back.mzd differs")
	}

	// A dictionary of content alone has no phrase book or tables to save.
	mzOK(t, dir, "dict", "info", "-save", "parts", "c.mzd")
	cid := filepath.Join("parts", dictIDString(plain.ID()))
	testFileIs(t, dir, cid+".content", []byte(content))
	for _, ext := range []string{".phrases.txt", ".tables.txt"} {
		if _, err := os.Stat(filepath.Join(dir, cid+ext)); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("%s: %v", cid+ext, err)
		}
	}
	// -safe doesn't overwrite.
	mzFail(t, dir, "exists", "dict", "info", "-safe", "-save", "parts", "d.mzd")
	mzOK(t, dir, "dict", "info", "-save", "parts", "d.mzd")

	// No part is saved over an input, and no input is removed as a stale comment.
	for name, b := range map[string][]byte{dictIDString(d.ID()) + ".txt": d.Bytes(), dictIDString(plain.ID()) + ".comment.txt": plain.Bytes()} {
		testWriteFiles(t, dir, map[string][]byte{name: b})
		mzFail(t, dir, "would overwrite an input", "dict", "info", "-save", ".", name)
		testFileIs(t, dir, name, b)
	}
}
