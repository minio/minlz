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
	"fmt"
	"slices"
	"sync"
	"unicode/utf8"

	"github.com/zeebo/xxh3"
)

// Dictionaries are described in SPEC_DICT.md.

const (
	// MaxDictContentSize is the largest content a dictionary can have.
	MaxDictContentSize = 128 << 10

	// dictMaxPhraseBook is the largest decoded phrase book: the count, 65535 lengths and as many entries of 64 bytes.
	dictMaxPhraseBook = 2 + 65535 + 65535*dictMaxEntry
	dictMaxEntry      = 64
	// dictPad is the number of zero bytes after the decoded content and phrase book, so copies can read past them.
	dictPad    = 64
	dictIDSize = 8

	dictFlagRepeat  = 1 << 0
	dictFlagTables  = 1 << 1
	dictFlagPhrases = 1 << 2
	dictFlagComment = 1 << 3

	// dictMaxComment is the size of the largest comment.
	dictMaxComment = 16 << 10

	// dictMaxSize bounds the size of a dictionary: the ID, the flags, the comment, the repeat position, 19 tables
	// of at most 129 bytes, and the blocks of the phrase book and the content, with every varint in 10 bytes.
	dictMaxSize = dictIDSize + 1 + (10 + 11 + dictMaxComment) + 10 + (10 + 5 + 19*129) + (10 + 11 + dictMaxPhraseBook) + (11 + MaxDictContentSize)
)

// ErrDictMissing reports that a block or stream needs a dictionary that wasn't given.
var ErrDictMissing = errors.New("minlz: dictionary missing")

// DictMissingError reports the ID of a dictionary that a stream needs, which the reader wasn't given.
// It matches ErrDictMissing with errors.Is.
type DictMissingError struct {
	ID uint64
}

func (e DictMissingError) Error() string {
	return "minlz: dictionary " + dictIDString(e.ID) + " missing"
}

// dictIDString formats a dictionary ID for people: 16 hex digits in groups of 4, as mz names dictionary files.
func dictIDString(id uint64) string {
	return fmt.Sprintf("%04x-%04x-%04x-%04x", id>>48, id>>32&0xffff, id>>16&0xffff, id&0xffff)
}

// Is reports whether err is ErrDictMissing.
func (e DictMissingError) Is(err error) bool {
	return err == ErrDictMissing
}

// Dict is a dictionary (SPEC_DICT.md), made by NewDict or ParseDict.
// It is immutable, so it can be shared by any number of encoders and decoders.
// A zero Dict is no dictionary: the methods that return an error reject it, the others describe an empty one with ID 0,
// and the options of writers, readers and searchers reject it, as do readers and searchers from a resolver.
type Dict struct {
	// stored is the dictionary as parsed or created, and bare is stored without its comment, which streams embed.
	// The ID hashes bare after the ID.
	stored, bare []byte
	id           uint64
	comment      string
	// content is the decoded content, with dictPad zero bytes of capacity after it.
	content []byte
	// repeat is the repeat offset that blocks start with.
	repeat int
	// tables holds the dictionary tables after their size, or nil without tables.
	tables []byte
	// tabs holds the dictionary tables as built from tables, or nil without tables.
	tabs *dictTables
	// phrases is the decoded phrase book, or nil without one.
	phrases *dictPhrases

	encOnce sync.Once
	enc     *dictEnc
}

// phraseKeyed is one of the tables of dictPhrases, which is built once.
type phraseKeyed struct {
	once sync.Once
	t    phraseTab
}

// dictPhrases is a decoded phrase book (SPEC_DICT.md 1.4).
type dictPhrases struct {
	// buf holds the decoded phrase book, and dictPad zero bytes after it.
	buf []byte
	// dir gives each entry number its offset in buf, or'ed with its length<<24.
	// Numbers from the count up have length 0, as the format says.
	dir *[65536]uint32
	// count is the number of entries.
	count int

	// The indexes of the encoders, built at first use.
	chainOnce sync.Once
	chains    *phraseChains
	// keyed has the tables of the fast levels by the bytes and bits of their hash, from 4 and 8.
	keyed [5][10]phraseKeyed
}

// chainIndex returns the index of Smallest and Ultra.
func (p *dictPhrases) chainIndex() *phraseChains {
	p.chainOnce.Do(func() { p.chains = newPhraseChains(p) })
	return p.chains
}

// keyTab returns the table of the parsers whose match table hashes hash bytes to bits bits.
func (p *dictPhrases) keyTab(hash, bits uint8) *phraseTab {
	k := &p.keyed[hash-4][bits-8]
	k.once.Do(func() { k.t = phraseTab{t: newPhraseSlots(p.buf, p.dir, p.count, hash, bits), dir: p.dir, buf: p.buf} })
	return &k.t
}

// ParseDict parses a serialized dictionary, and checks all of it.
// b is copied, so it can be reused after the call.
func ParseDict(b []byte) (*Dict, error) {
	if len(b) > dictMaxSize {
		return nil, ErrCorrupt
	}
	return parseDict(bytes.Clone(b))
}

// parseDict is ParseDict, which keeps b.
func parseDict(b []byte) (*Dict, error) {
	// The smallest dictionary is the ID, the flags and the single byte of an empty content.
	if len(b) < dictIDSize+2 {
		return nil, ErrCorrupt
	}
	flags, rest := b[dictIDSize], b[dictIDSize+1:]
	section := func() ([]byte, bool) {
		v, n := binary.Uvarint(rest)
		if n <= 0 || v > uint64(len(rest)-n) {
			return nil, false
		}
		s := rest[n : n+int(v)]
		rest = rest[n+int(v):]
		return s, true
	}
	d := Dict{stored: b, bare: b, id: binary.LittleEndian.Uint64(b), repeat: 1}
	var ok bool
	var comment []byte
	if flags&dictFlagComment != 0 {
		if comment, ok = section(); !ok {
			return nil, ErrCorrupt
		}
		flags &^= dictFlagComment
		d.bare = slices.Concat(b[:dictIDSize], []byte{flags}, rest)
	}
	if xxh3.Hash(d.bare[dictIDSize:]) != d.id {
		return nil, ErrCorrupt
	}
	if flags&^(dictFlagRepeat|dictFlagTables|dictFlagPhrases) != 0 {
		return nil, ErrUnsupported
	}
	pos := -1
	if flags&dictFlagRepeat != 0 {
		v, n := binary.Uvarint(rest)
		if n <= 0 || v >= MaxDictContentSize {
			return nil, ErrCorrupt
		}
		pos, rest = int(v), rest[n:]
	}
	var phrases []byte
	if flags&dictFlagTables != 0 {
		if d.tables, ok = section(); !ok {
			return nil, ErrCorrupt
		}
	}
	if flags&dictFlagPhrases != 0 {
		if phrases, ok = section(); !ok {
			return nil, ErrCorrupt
		}
	}
	var err error
	if d.content, err = dictSectionBlock(rest, MaxDictContentSize); err != nil {
		return nil, err
	}
	if pos >= 0 {
		if pos >= len(d.content) {
			return nil, ErrCorrupt
		}
		d.repeat = len(d.content) - pos
	}
	if d.tables != nil {
		if err := d.checkTables(); err != nil {
			return nil, err
		}
	}
	if phrases != nil {
		if d.phrases, err = parseDictPhrases(phrases); err != nil {
			return nil, err
		}
	}
	if comment != nil {
		c, err := dictSectionBlock(comment, dictMaxComment)
		if err != nil {
			return nil, err
		}
		if !utf8.Valid(c) {
			return nil, ErrCorrupt
		}
		d.comment = string(c)
	}
	return &d, nil
}

// NewDict returns a dictionary with only content, at most MaxDictContentSize bytes,
// and the repeat position repeat in it, or none if repeat is negative.
// It is stored in the form of SPEC_DICT.md Appendix B, with the repeat position if any,
// so the same content and repeat position always get the same ID. All negative repeat values give the same ID.
// content is copied, so it can be reused after the call.
func NewDict(content []byte, repeat int) (*Dict, error) {
	if len(content) > MaxDictContentSize {
		return nil, ErrTooLarge
	}
	if repeat >= len(content) {
		return nil, errDictRepeat
	}
	b := make([]byte, dictIDSize+1, dictIDSize+1+binary.MaxVarintLen32+2+len(content))
	if repeat >= 0 {
		b[dictIDSize] = dictFlagRepeat
		b = binary.AppendUvarint(b, uint64(repeat))
	}
	b = encodeUncompressed(b, content)
	binary.LittleEndian.PutUint64(b, xxh3.Hash(b[dictIDSize:]))
	return parseDict(b)
}

var (
	errDictRepeat  = errors.New("minlz: repeat position is not in the content")
	errDictComment = errors.New("minlz: a dictionary comment must be valid UTF-8 of at most 16384 bytes")
	errDictZero    = errors.New("minlz: dictionary not made by NewDict or ParseDict")
)

// notDict reports whether d is nil or a zero Dict. NewDict and ParseDict always set stored, and a repeat offset
// of at least 1, which the decoders and encoders rely on.
func notDict(d *Dict) bool {
	return d == nil || d.stored == nil
}

// ContentSize returns the size of the content of the dictionary.
// In streams, blocks hold the block size minus this (WriterBlockSize).
func (d *Dict) ContentSize() int {
	return len(d.content)
}

// DictInfo describes the sections of a dictionary (SPEC_DICT.md 1).
type DictInfo struct {
	ContentSize int
	// RepeatPosition is the repeat position in the content, or -1 if the dictionary has none.
	RepeatPosition int
	// PhraseEntries is the number of entries of the phrase book, and PhraseBytes the sum of their lengths.
	// Both are -1 without a phrase book.
	PhraseEntries, PhraseBytes int
	// Tables are the numbers of dictionary tables of the tokens, literal lengths, offset symbols, escapes and literals.
	Tables [5]int
	// CommentSize is the size of the comment in bytes, 0 without one.
	CommentSize int
}

// Info describes the sections of the dictionary.
func (d *Dict) Info() DictInfo {
	i := DictInfo{ContentSize: len(d.content), RepeatPosition: -1, PhraseEntries: -1, PhraseBytes: -1, CommentSize: len(d.comment)}
	// Only the flag tells a repeat position at the last byte from none: both give repeat offset 1.
	if d.stored != nil && d.stored[dictIDSize]&dictFlagRepeat != 0 {
		i.RepeatPosition = len(d.content) - d.repeat
	}
	if p := d.phrases; p != nil {
		i.PhraseEntries, i.PhraseBytes = p.count, len(p.buf)-p.count-(dictPad+2)
	}
	if d.tabs != nil {
		i.Tables = d.tabs.n
	}
	return i
}

// ID returns the ID of the dictionary: the XXH3 hash of its bytes after the ID, without the comment (SPEC_DICT.md 1.1).
// Dictionaries that differ only in their comments have the same ID.
//
// IDs have 64 bits, so they are not globally unique: among n different dictionaries, two share an ID
// with a probability of about n²/2^65. Don't mix more dictionaries in one context, such as those given to
// ReaderDicts or found by a ReaderDictResolver, than that risk allows. The hash is not cryptographic:
// a dictionary with a given ID is easy to make, so an ID doesn't prove where a dictionary came from.
func (d *Dict) ID() uint64 {
	return d.id
}

// Bytes returns the serialized dictionary, with its comment, which ParseDict reads.
// The bytes must not be modified.
func (d *Dict) Bytes() []byte {
	return d.stored
}

// Comment returns the comment of the dictionary, or "" if it has none.
func (d *Dict) Comment() string {
	return d.comment
}

// WithComment returns a copy of d with the comment text instead of its own, or without a comment if text is empty.
// The copy has the ID of d. A comment must be valid UTF-8 of at most 16384 bytes.
func (d *Dict) WithComment(text string) (*Dict, error) {
	switch {
	case d.stored == nil:
		return nil, errDictZero
	case len(text) > dictMaxComment || !utf8.ValidString(text):
		return nil, errDictComment
	}
	if text == "" {
		return parseDict(d.bare)
	}
	// Stored as it is, the comment can be read in the file.
	blk := encodeUncompressed(nil, []byte(text))
	return parseDict(slices.Concat(d.bare[:dictIDSize], []byte{d.bare[dictIDSize] | dictFlagComment},
		binary.AppendUvarint(nil, uint64(len(blk))), blk, d.bare[dictIDSize+1:]))
}

// Encode returns the encoded form of src, a block that may use the dictionary (SPEC_DICT.md 2).
// The returned slice may be a sub-slice of dst if dst was large enough to hold the entire encoded block.
// Otherwise, a newly allocated slice will be returned.
// Neither src nor the dictionary (Bytes) may overlap dst, including its spare capacity: no byte of them may be in
// dst[:cap(dst)]. It is valid to pass a nil dst.
//
// The content and src must fit in a block together: at levels other than LevelUncompressed, Encode returns
// ErrTooLarge if ContentSize()+len(src) is above MaxBlockSize. With 128 KiB of content, src can be 8 MiB less 128 KiB.
// Writers with the dictionary make their blocks this much smaller (WriterBlockSize).
func (d *Dict) Encode(dst, src []byte, level int, opts ...EncodeOption) ([]byte, error) {
	if d.stored == nil {
		return nil, errDictZero
	}
	o, err := encodeOptions(opts)
	if err != nil {
		return nil, err
	}
	switch level {
	case LevelSuperFast, LevelFastest, LevelBalanced, LevelSmallest, LevelUltra:
		return d.encodeMinLZ(dst, src, level, nil)
	case LevelSuperFastSIMD, LevelFastestSIMD, LevelBalancedSIMD, LevelSmallestSIMD, LevelUltraSIMD,
		LevelSuperFastSIMD | LevelSIMDDelta, LevelFastestSIMD | LevelSIMDDelta, LevelBalancedSIMD | LevelSIMDDelta:
		return d.encodeSIMDSink(dst, src, level, nil, o)
	case LevelUncompressed:
		return Encode(dst, src, level)
	}
	return nil, ErrInvalidLevel
}

// Decode returns the decoded form of src, a block that may use the dictionary.
// Blocks of type 0 and 1 decode as with the package Decode.
//
// The output starts either at dst[0], or after a copy of the content in dst,
// so use the returned slice. Room in dst for the content plus the block avoids allocations, and decodes
// large blocks faster: with less room, the content stays in place, which costs more for each copy.
// Neither src nor the dictionary (Bytes) may overlap dst, including its spare capacity: no byte of them may be in
// dst[:cap(dst)]. It is valid to pass a nil dst.
func (d *Dict) Decode(dst, src []byte) ([]byte, error) {
	if d.stored == nil {
		return nil, errDictZero
	}
	typ, size, block, err := d.blockHeader(src)
	switch {
	case err != nil:
		return nil, err
	case typ == simdDictBlockType || typ == simdPhraseBlockType:
		// The 64 byte rule counts the header varint.
		return d.decodeSIMD(dst, src[1:], size, typ == simdPhraseBlockType)
	case typ == minLZDictBlockType || typ == minLZPhraseBlockType:
		return d.decodeMinLZ(dst, block, size, typ == minLZPhraseBlockType)
	}
	return Decode(dst, src)
}

// Block types of blocks that use a dictionary (SPEC_DICT.md 2).
const (
	simdDictBlockType    = 2
	minLZDictBlockType   = 3
	simdPhraseBlockType  = 4
	minLZPhraseBlockType = 5
)

// blockHeader returns the type and decoded size of the block src, which starts with its indicator byte,
// and the block after its header varint. It returns type 0 for blocks that don't use a dictionary,
// whatever their header, so Decode handles them.
func (d *Dict) blockHeader(src []byte) (typ, size int, block []byte, err error) {
	if len(src) < 2 || src[0] != 0 {
		return 0, 0, nil, nil
	}
	v, n := binary.Uvarint(src[1:])
	if n <= 0 || v>>24 < simdDictBlockType || v > 0xffffffff {
		return 0, 0, nil, nil
	}
	typ, size = int(v>>24), int(v&(1<<24-1))
	switch {
	case typ > minLZPhraseBlockType:
		return 0, 0, nil, ErrUnsupported
	case size == 0 || len(d.content)+size > MaxBlockSize:
		return 0, 0, nil, ErrCorrupt
	case typ >= simdPhraseBlockType && d.phrases == nil:
		return 0, 0, nil, ErrCorrupt
	}
	return typ, size, src[1+n:], nil
}

// dictSectionBlock decodes the block of a dictionary section (SPEC_DICT.md 1.6), which decodes to at most limit bytes.
// The output has dictPad zero bytes of capacity after it.
func dictSectionBlock(b []byte, limit int) ([]byte, error) {
	ok, lits, simd, block, size, err := isMinLZ(b)
	if err != nil || !ok || size > limit {
		return nil, ErrCorrupt
	}
	out := make([]byte, size, size+dictPad)
	switch {
	case lits:
		copy(out, block)
	case simd:
		if decodeSIMD(out, block) != nil {
			return nil, ErrCorrupt
		}
	default:
		if minLZDecode(out, block) != 0 {
			return nil, ErrCorrupt
		}
	}
	return out, nil
}

// parseDictPhrases decodes and checks the phrase book block b (SPEC_DICT.md 1.4).
func parseDictPhrases(b []byte) (*dictPhrases, error) {
	buf, err := dictSectionBlock(b, dictMaxPhraseBook)
	if err != nil {
		return nil, err
	}
	buf = buf[:len(buf)+dictPad]
	dir, count, ok := dictPhraseDir(buf)
	if !ok {
		return nil, ErrCorrupt
	}
	return &dictPhrases{buf: buf, dir: dir, count: count}, nil
}

// dictPhraseDir checks a phrase book, which has dictPad more bytes after it in b, and returns the offset and length of
// each entry, as dictPhrases has them, and the number of entries.
//
//lean:ensures ok ==> phrases(b, dir, count)
func dictPhraseDir(b []byte) (dir *[65536]uint32, count int, ok bool) {
	size := len(b) - dictPad
	if size < 2 {
		return nil, 0, false
	}
	count = int(binary.LittleEndian.Uint16(b))
	if size < 2+count {
		return nil, 0, false
	}
	dir = new([65536]uint32)
	off := 2 + count
	//lean:invariant 0 <= count && count <= 65535 && 2+count <= off && off <= 2+count+dictMaxEntry*i && listed(dir, i, off)
	for i, l := range b[2 : 2+count] {
		if l > dictMaxEntry {
			return nil, 0, false
		}
		dir[i] = uint32(off) | uint32(l)<<24
		off += int(l)
	}
	return dir, count, off == size
}

// checkTables checks the dictionary tables (SPEC_DICT.md 1.3), and builds them.
func (d *Dict) checkTables() (err error) {
	d.tabs, err = parseDictTables(d.tables)
	return err
}
