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

package minlz

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/zeebo/xxh3"
)

// testDictBytes returns a serialized dictionary with flags and the parts after them, with its ID.
func testDictBytes(flags byte, parts ...[]byte) []byte {
	b := append(make([]byte, dictIDSize), flags)
	for _, p := range parts {
		b = append(b, p...)
	}
	binary.LittleEndian.PutUint64(b, xxh3.Hash(b[dictIDSize:]))
	return b
}

// testSection returns b as a dictionary section: its size, then b.
func testSection(b []byte) []byte {
	return append(binary.AppendUvarint(nil, uint64(len(b))), b...)
}

// testPhraseBook returns the decoded form of a phrase book with entries.
func testPhraseBook(entries ...string) []byte {
	b := binary.LittleEndian.AppendUint16(nil, uint16(len(entries)))
	for _, e := range entries {
		b = append(b, byte(len(e)))
	}
	for _, e := range entries {
		b = append(b, e...)
	}
	return b
}

func TestNewDict(t *testing.T) {
	content := []byte("a dictionary of content alone")
	d, err := NewDict(content, -1)
	if err != nil {
		t.Fatal(err)
	}
	want := testDictBytes(0, []byte{0, 0}, content)
	if !bytes.Equal(d.Bytes(), want) {
		t.Fatalf("got %x, want %x", d.Bytes(), want)
	}
	// The ID of content alone must never change: other implementations make the same dictionary.
	if got, want := d.ID(), uint64(0x36807aae2472a609); got != want {
		t.Errorf("ID %016x, want %016x", got, want)
	}
	if !bytes.Equal(d.content, content) || d.repeat != 1 || d.phrases != nil || d.tables != nil {
		t.Errorf("content %q, repeat %d", d.content, d.repeat)
	}
	content[0] = 'b'
	if d.content[0] != 'a' {
		t.Error("content not copied")
	}

	d, err = NewDict(content, 2)
	if err != nil {
		t.Fatal(err)
	}
	if want := testDictBytes(dictFlagRepeat, []byte{2, 0, 0}, content); !bytes.Equal(d.Bytes(), want) {
		t.Fatalf("got %x, want %x", d.Bytes(), want)
	}
	if d.repeat != len(content)-2 {
		t.Errorf("repeat offset %d, want %d", d.repeat, len(content)-2)
	}

	d, err = NewDict(nil, -1)
	if err != nil {
		t.Fatal(err)
	}
	if want := testDictBytes(0, []byte{0}); !bytes.Equal(d.Bytes(), want) || len(d.Bytes()) != 10 {
		t.Fatalf("got %x, want %x", d.Bytes(), want)
	}

	for _, tc := range []struct {
		content []byte
		repeat  int
		err     error
	}{
		{nil, 0, errDictRepeat},
		{content, len(content), errDictRepeat},
		{make([]byte, MaxDictContentSize+1), -1, ErrTooLarge},
	} {
		if _, err := NewDict(tc.content, tc.repeat); err != tc.err {
			t.Errorf("content %d, repeat %d: got %v, want %v", len(tc.content), tc.repeat, err, tc.err)
		}
	}
	if _, err := NewDict(make([]byte, MaxDictContentSize), MaxDictContentSize-1); err != nil {
		t.Error(err)
	}
}

func TestParseDict(t *testing.T) {
	content := bytes.Repeat([]byte("dictionary content "), 100)
	compressed, err := Encode(nil, content, LevelBalanced)
	if err != nil {
		t.Fatal(err)
	}
	simd, err := Encode(nil, content, LevelBalancedSIMD)
	if err != nil {
		t.Fatal(err)
	}
	book := testPhraseBook("first", "", "second entry", string(bytes.Repeat([]byte{'x'}, dictMaxEntry)))
	stored := encodeUncompressed(nil, content)

	for _, c := range [][]byte{compressed, simd, stored} {
		b := testDictBytes(dictFlagRepeat|dictFlagPhrases, []byte{5}, testSection(encodeUncompressed(nil, book)), c)
		d, err := ParseDict(b)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(d.content, content) || cap(d.content) < len(content)+dictPad {
			t.Fatal("content mismatch")
		}
		if d.repeat != len(content)-5 || d.ID() != binary.LittleEndian.Uint64(b) || !bytes.Equal(d.Bytes(), b) {
			t.Fatalf("repeat %d, ID %x", d.repeat, d.ID())
		}
		p := d.phrases
		if p == nil || p.count != 4 || cap(p.buf) < len(p.buf)+dictPad {
			t.Fatal("phrase book missing")
		}
		for i, want := range []string{"first", "", "second entry", string(bytes.Repeat([]byte{'x'}, dictMaxEntry)), "", ""} {
			e := p.dir[i]
			if got := string(p.buf[e&(1<<24-1) : e&(1<<24-1)+e>>24]); got != want {
				t.Errorf("entry %d: got %q, want %q", i, got, want)
			}
		}
		if p.dir[65535] != 0 {
			t.Error("entry 65535 has bytes")
		}
	}

	d, err := ParseDict(testDictBytes(dictFlagPhrases, testSection(encodeUncompressed(nil, testPhraseBook())), []byte{0}))
	if err != nil || d.phrases == nil || d.phrases.count != 0 || len(d.content) != 0 || d.repeat != 1 {
		t.Fatalf("empty phrase book and content: %v", err)
	}
}

func TestParseDictInvalid(t *testing.T) {
	content := encodeUncompressed(nil, []byte("content"))
	book := func(entries ...string) []byte {
		return testSection(encodeUncompressed(nil, testPhraseBook(entries...)))
	}
	valid := testDictBytes(0, content)
	if _, err := ParseDict(valid); err != nil {
		t.Fatal(err)
	}
	compressed, err := Encode(nil, bytes.Repeat([]byte("content "), 64), LevelFastest)
	if err != nil {
		t.Fatal(err)
	}
	dictBlock := append([]byte{0}, binary.AppendUvarint(nil, minLZDictBlockType<<24|7)...)
	dictBlock = append(dictBlock, content[2:]...)
	badID := bytes.Clone(valid)
	badID[0]++

	for _, tc := range []struct {
		name string
		b    []byte
		err  error
	}{
		{"short", valid[:9], ErrCorrupt},
		{"no-content", testDictBytes(0), ErrCorrupt},
		{"id", badID, ErrCorrupt},
		{"reserved-flag", testDictBytes(1<<3, content), ErrUnsupported},
		{"repeat-at-end", testDictBytes(dictFlagRepeat, []byte{7}, content), ErrCorrupt},
		{"repeat-empty-content", testDictBytes(dictFlagRepeat, []byte{0, 0}), ErrCorrupt},
		{"repeat-11-bytes", testDictBytes(dictFlagRepeat, bytes.Repeat([]byte{0x80}, 10), []byte{0}, content), ErrCorrupt},
		{"repeat-no-content", testDictBytes(dictFlagRepeat, []byte{0}), ErrCorrupt},
		{"tables-past-end", testDictBytes(dictFlagTables, []byte{100}, content), ErrCorrupt},
		{"phrases-past-end", testDictBytes(dictFlagPhrases, []byte{100}, content), ErrCorrupt},
		{"phrases-no-content", testDictBytes(dictFlagPhrases, book("a")), ErrCorrupt},
		{"snappy-content", testDictBytes(0, []byte{1, 'a'}), ErrCorrupt},
		{"dict-block-content", testDictBytes(0, dictBlock), ErrCorrupt},
		{"content-trailing", testDictBytes(0, append(bytes.Clone(compressed), 0)), ErrCorrupt},
		{"content-too-large", testDictBytes(0, encodeUncompressed(nil, make([]byte, MaxDictContentSize+1))), ErrCorrupt},
		{"entry-too-long", testDictBytes(dictFlagPhrases, book(string(make([]byte, dictMaxEntry+1))), content), ErrCorrupt},
		{"phrases-short", testDictBytes(dictFlagPhrases, testSection([]byte{0, 0, 1}), content), ErrCorrupt},
		{"phrases-count", testDictBytes(dictFlagPhrases, testSection(encodeUncompressed(nil, []byte{3, 0, 1, 1})), content), ErrCorrupt},
		{"phrases-extra", testDictBytes(dictFlagPhrases, testSection(encodeUncompressed(nil, append(testPhraseBook("ab"), 'c'))), content), ErrCorrupt},
		{"phrases-missing", testDictBytes(dictFlagPhrases, testSection(encodeUncompressed(nil, testPhraseBook("ab")[:4])), content), ErrCorrupt},
	} {
		if _, err := ParseDict(tc.b); !errors.Is(err, tc.err) {
			t.Errorf("%s: got %v, want %v", tc.name, err, tc.err)
		}
	}
}

func TestDecodeDictMissing(t *testing.T) {
	for typ := uint64(simdDictBlockType); typ <= minLZPhraseBlockType; typ++ {
		b := append([]byte{0}, binary.AppendUvarint(nil, typ<<24|100)...)
		b = append(b, make([]byte, 10)...)
		if _, err := Decode(nil, b); err != ErrDictMissing {
			t.Errorf("type %d: got %v", typ, err)
		}
		if _, err := DecodedLen(b); err != ErrDictMissing {
			t.Errorf("type %d: DecodedLen got %v", typ, err)
		}
	}
}
