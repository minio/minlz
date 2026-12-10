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

package reference

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"unicode/utf8"

	"github.com/zeebo/xxh3"
)

const (
	// maxDictContent is the largest content of a dictionary (SPEC_DICT.md 1.5).
	maxDictContent = 128 << 10
	// maxEntry is the longest entry of a phrase book (SPEC_DICT.md 1.4).
	maxEntry = 64
	// maxPhraseBook is the largest decoded phrase book: the count, and 65535 lengths and entries.
	maxPhraseBook = 2 + 65535 + 65535*maxEntry
	// maxComment is the largest comment (SPEC_DICT.md 1.7).
	maxComment = 16384
)

// Dict is a dictionary, as specified in SPEC_DICT.md.
type Dict struct {
	id      uint64
	comment string
	content []byte
	// repeat is the repeat offset that blocks start with (2.1): 1, or from the repeat position pos, which is -1 without one.
	repeat, pos int
	// tables holds the dictionary tables of each stream, and modes their modes. The offset bits have none (1.3).
	tables [streamLiterals + 1][]*pivcoTable
	modes  [streamLiterals + 1][]int
	// phrases is set if the dictionary has a phrase book, which holds entries (1.4).
	phrases bool
	entries [][]byte
}

// errNotParsed reports a Dict that ParseDict didn't make, such as a zero Dict.
var errNotParsed = errors.New("dictionary not made by ParseDict")

// tableStreams are the streams of the dictionary tables, in their order (1.3).
var tableStreams = [...]int{streamTokens, streamLitLens, streamOffsets, streamEscapes, streamLiterals}

// ParseDict is a reference parser of dictionaries, as specified in SPEC_DICT.md.
// It checks all of the dictionary, with the checks of SPEC_DICT.md A.1.
// This implementation is not optimized for speed, but for readability.
func ParseDict(b []byte) (*Dict, error) {
	// A stored content or phrase book decodes to a part of b, which the caller may change.
	b = bytes.Clone(b)
	if len(b) < 8 {
		return nil, errors.New("dictionary ends before its content block")
	}
	d := Dict{id: binary.LittleEndian.Uint64(b), repeat: 1, pos: -1}
	b = b[8:]
	if len(b) == 0 {
		return nil, errors.New("dictionary ends before its content block")
	}
	flags := b[0]
	b = b[1:]
	// section returns the next section, which follows its size.
	section := func(name string) ([]byte, error) {
		size, n := binary.Uvarint(b)
		switch {
		case n <= 0:
			return nil, fmt.Errorf("invalid %s size", name)
		case size > uint64(len(b)-n):
			return nil, fmt.Errorf("%s size %d past the end of the dictionary", name, size)
		}
		s := b[n : n+int(size)]
		b = b[n+int(size):]
		return s, nil
	}
	var comment []byte
	var err error
	if flags&8 != 0 {
		if comment, err = section("comment"); err != nil {
			return nil, err
		}
	}
	// The ID hashes the dictionary without its comment (1.1).
	if xxh3.Hash(append([]byte{flags &^ 8}, b...)) != d.id {
		return nil, fmt.Errorf("ID %016x is not the hash of the dictionary", d.id)
	}
	if flags>>4 != 0 {
		return nil, fmt.Errorf("reserved flags set: %#x", flags)
	}
	var pos uint64
	if flags&1 != 0 {
		var n int
		if pos, n = binary.Uvarint(b); n <= 0 {
			return nil, errors.New("invalid repeat position")
		}
		b = b[n:]
	}
	var tables, phrases []byte
	if flags&2 != 0 {
		if tables, err = section("tables"); err != nil {
			return nil, err
		}
	}
	if flags&4 != 0 {
		if phrases, err = section("phrase book"); err != nil {
			return nil, err
		}
	}
	if len(b) == 0 {
		return nil, errors.New("dictionary ends before its content block")
	}
	if d.content, err = sectionBlock(b, maxDictContent); err != nil {
		return nil, fmt.Errorf("content: %w", err)
	}
	if flags&1 != 0 {
		if pos >= uint64(len(d.content)) {
			return nil, fmt.Errorf("repeat position %d not in the content of %d bytes", pos, len(d.content))
		}
		d.repeat, d.pos = len(d.content)-int(pos), int(pos)
	}
	if flags&2 != 0 {
		if d.tables, d.modes, err = parseTables(tables); err != nil {
			return nil, err
		}
	}
	if flags&4 != 0 {
		if d.entries, err = parsePhrases(phrases); err != nil {
			return nil, err
		}
		d.phrases = true
	}
	if flags&8 != 0 {
		c, err := sectionBlock(comment, maxComment)
		switch {
		case err != nil:
			return nil, fmt.Errorf("comment: %w", err)
		case !utf8.Valid(c):
			return nil, errors.New("comment is not valid UTF-8")
		}
		d.comment = string(c)
	}
	return &d, nil
}

// ID returns the ID of the dictionary (SPEC_DICT.md 1.1).
func (d *Dict) ID() uint64 {
	return d.id
}

// Comment returns the comment, or "" without one (SPEC_DICT.md 1.7).
func (d *Dict) Comment() string {
	return d.comment
}

// Entries returns the entries of the phrase book, which must not be modified, or nil without one (SPEC_DICT.md 1.4).
func (d *Dict) Entries() [][]byte {
	if !d.phrases {
		return nil
	}
	return d.entries
}

// Content returns the content, which must not be modified (SPEC_DICT.md 1.5).
func (d *Dict) Content() []byte {
	return d.content
}

// RepeatPosition returns the repeat position, or -1 if the dictionary has none (SPEC_DICT.md 1.2).
func (d *Dict) RepeatPosition() int {
	return d.pos
}

// DictTable is a dictionary table (SPEC_DICT.md 1.3).
type DictTable struct {
	// Mode is 2 for code lengths, 3 for class lengths, and 4 for class lengths of the delta layout of the literals.
	Mode int
	// Lens holds the code length of each value, 0 for values without a code.
	Lens [256]uint8
}

// Tables returns the dictionary tables of the tokens, literal lengths, offset symbols, escapes and literals,
// in this order, and each stream's in the order of the dictionary (SPEC_DICT.md 1.3).
func (d *Dict) Tables() (tables [len(tableStreams)][]DictTable) {
	for i, k := range tableStreams {
		for j, t := range d.tables[k] {
			tables[i] = append(tables[i], DictTable{Mode: d.modes[k][j], Lens: t.lens})
		}
	}
	return tables
}

// parseTables reads the dictionary tables section b, after its size, and returns the tables and their modes (SPEC_DICT.md 1.3).
func parseTables(b []byte) (tables [streamLiterals + 1][]*pivcoTable, modes [streamLiterals + 1][]int, err error) {
	if len(b) < len(tableStreams) {
		return tables, modes, errors.New("dictionary tables end before their counts")
	}
	counts := b[:len(tableStreams)]
	b = b[len(tableStreams):]
	for i, k := range tableStreams {
		limit := 4
		if k == streamLiterals {
			limit = 3
		}
		if int(counts[i]) > limit {
			return tables, modes, fmt.Errorf("%d dictionary tables of the %s, above %d", counts[i], simdStreams[k].name, limit)
		}
	}
	for i, k := range tableStreams {
		for j := range int(counts[i]) {
			if len(b) == 0 {
				return tables, modes, fmt.Errorf("dictionary tables end before table %d of the %s", j, simdStreams[k].name)
			}
			mode := int(b[0])
			if mode != modeCodeLengths && mode != modeClassLengths && (mode != modeDeltaLengths || k != streamLiterals) {
				return tables, modes, fmt.Errorf("dictionary table %d of the %s in mode %d", j, simdStreams[k].name, mode)
			}
			// Token tables have the layout of type 4 blocks (2.4).
			t, n, err := readTable(k, mode, b[1:], true)
			if err != nil {
				return tables, modes, fmt.Errorf("dictionary table %d: %w", j, err)
			}
			tables[k], modes[k] = append(tables[k], t), append(modes[k], mode)
			b = b[1+n:]
		}
	}
	if len(b) != 0 {
		return tables, modes, fmt.Errorf("%d bytes after the dictionary tables", len(b))
	}
	return tables, modes, nil
}

// parsePhrases decodes the phrase book block b, and returns its entries (SPEC_DICT.md 1.4).
func parsePhrases(b []byte) ([][]byte, error) {
	p, err := sectionBlock(b, maxPhraseBook)
	if err != nil {
		return nil, fmt.Errorf("phrase book: %w", err)
	}
	if len(p) < 2 {
		return nil, errors.New("phrase book ends before its count")
	}
	count := int(binary.LittleEndian.Uint16(p))
	if len(p) < 2+count {
		return nil, fmt.Errorf("phrase book of %d entries ends before their lengths", count)
	}
	lens, rest := p[2:2+count], p[2+count:]
	entries := make([][]byte, count)
	for i, l := range lens {
		switch {
		case l > maxEntry:
			return nil, fmt.Errorf("entry %d of %d bytes, above %d", i, l, maxEntry)
		case int(l) > len(rest):
			return nil, fmt.Errorf("phrase book ends in entry %d", i)
		}
		entries[i], rest = rest[:l:l], rest[l:]
	}
	if len(rest) != 0 {
		return nil, fmt.Errorf("%d bytes after the entries of the phrase book", len(rest))
	}
	return entries, nil
}

// sectionBlock decodes b, the block of a phrase book or content, which is of type 0 or 1 (SPEC_DICT.md 1.6)
// and decodes to at most limit bytes. The limit is checked first, so a header can't make the decoders allocate more.
func sectionBlock(b []byte, limit int) ([]byte, error) {
	typ, size, rest, _ := blockHeader(b)
	if typ == 0 && size == 0 {
		// The block holds its bytes as they are.
		size = len(rest)
	}
	switch {
	case size > limit:
		return nil, fmt.Errorf("block decodes to %d bytes, above %d", size, limit)
	case typ == 0:
		return DecodeBlock(b)
	case typ == 1:
		return DecodeSIMDBlock(b)
	}
	return nil, fmt.Errorf("block of type %d, not 0 or 1", typ)
}

// blockHeader returns the type and decoded size of the block src, which starts with its indicator byte,
// and the block after its header. It returns false if src doesn't start with an indicator byte of 0
// and a header varint of at most 32 bits.
func blockHeader(src []byte) (typ, size int, rest []byte, ok bool) {
	if len(src) < 2 || src[0] != 0 {
		return 0, 0, nil, false
	}
	v, n := binary.Uvarint(src[1:])
	if n <= 0 || v >= 1<<32 {
		return 0, 0, nil, false
	}
	return int(v >> 24), int(v & (1<<24 - 1)), src[1+n:], true
}

// DecodeBlockDict is a reference decoder of blocks that may use the dictionary d, as specified in SPEC_DICT.md.
// src is the block, including its indicator byte. Blocks of type 0 and 1 decode as with DecodeBlock and DecodeSIMDBlock,
// and d may be nil for them. The output does not include the content.
// This implementation is not optimized for speed, but for readability.
func DecodeBlockDict(d *Dict, src []byte) ([]byte, error) {
	return WalkBlockDict(d, src, nil)
}

// DictWalker receives the operations of a block from WalkBlockDict, in block order. Nil functions are not called.
// Positions count from the start of the output of the block, so a copy from the content of the dictionary
// starts before position 0, at its position minus its offset.
type DictWalker struct {
	// Literals gets each run of literals: its position and length.
	Literals func(pos, n int)
	// Copy gets each match and repeat of 1 byte or more: its position, length and offset,
	// and whether it repeats the offset of the operation before.
	Copy func(pos, length, offset int, repeat bool)
	// Entry gets each entry operation of a block of type 4 or 5: its position and entry number,
	// which copies nothing if it is not below the count of the phrase book (SPEC_DICT.md 1.4).
	Entry func(pos, num int)
	// SIMD, if set, gets the contents of SIMD blocks, of types 1, 2 and 4, as from WalkSIMDBlock.
	// Its modes are those of the records, so in types 2 and 4 they may select dictionary tables (SPEC_DICT.md 2.3).
	// Its Op is not called for entry operations.
	SIMD *SIMDWalker
}

// simd returns the walker of the contents of SIMD blocks.
func (w *DictWalker) simd() *SIMDWalker {
	if w != nil && w.SIMD != nil {
		return w.SIMD
	}
	return &SIMDWalker{}
}

func (w *DictWalker) literals(pos, n int) {
	if w != nil && w.Literals != nil && n > 0 {
		w.Literals(pos, n)
	}
}

func (w *DictWalker) copy(pos, length, offset int, repeat bool) {
	if w != nil && w.Copy != nil && length > 0 {
		w.Copy(pos, length, offset, repeat)
	}
}

func (w *DictWalker) entry(pos, num int) {
	if w != nil && w.Entry != nil {
		w.Entry(pos, num)
	}
}

// WalkBlockDict is DecodeBlockDict, and reports the operations of the block to w, of any block type.
func WalkBlockDict(d *Dict, src []byte, w *DictWalker) ([]byte, error) {
	typ, size, rest, ok := blockHeader(src)
	switch {
	case !ok || typ == 0:
		return decodeBlock(src, w)
	case typ == 1:
		return decodeSIMDBlock(src, false, w.simd(), w, nil)
	case typ > 5:
		return nil, fmt.Errorf("reserved block type %d", typ)
	case d == nil:
		return nil, fmt.Errorf("block of type %d without a dictionary", typ)
	case d.repeat == 0:
		// ParseDict sets a repeat offset of at least 1.
		return nil, errNotParsed
	case typ >= 4 && !d.phrases:
		return nil, fmt.Errorf("block of type %d with a dictionary that has no phrase book", typ)
	case size == 0:
		return nil, fmt.Errorf("block of type %d with decoded size 0", typ)
	case len(d.content)+size > maxBlockSize:
		return nil, fmt.Errorf("content of %d bytes plus decoded size %d above 8 MiB", len(d.content), size)
	case typ == 2 || typ == 4:
		return decodeSIMDBlock(src, false, w.simd(), w, d)
	case size < len(rest):
		return nil, fmt.Errorf("block of %d bytes larger than its decoded size %d", len(rest), size)
	}
	return decodeMinLZ(rest, size, d, typ == 5, w)
}
