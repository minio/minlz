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

//go:generate go run . -out ../asm_amd64.s -stubs ../asm_amd64.go -pkg=minlz
//go:generate go tool asmfmt -w ../asm_amd64.s
//go:generate gofmt -w ../asm_amd64.go
// avo appends the -arch suffix to -out itself, so ../asm.s is written as
// ../asm_arm64.s. -stubs takes no such suffix and is spelled in full. The
// asymmetry is avo's, not a typo: spelling -out with the suffix already on it
// yields asm_arm64_arm64.s.
//go:generate go run . -out ../asm.s -stubs ../asm_arm64.go -arch arm64 -arm64gen -arm64-promote-stack-slots -pkg=minlz
//go:generate go tool asmfmt -w ../asm_arm64.s
//go:generate gofmt -w ../asm_arm64.go

import (
	"flag"
	"fmt"
	"math"
	"runtime"
	"strings"

	. "github.com/honeycombio/avo/build"
	"github.com/honeycombio/avo/buildtags"
	"github.com/honeycombio/avo/ir"
	. "github.com/honeycombio/avo/operand"
	"github.com/honeycombio/avo/reg"
)

const (
	// insert extra checks here and there.
	debug = false
	// matchOffsetCMOV is true if we should use CMOV to check match offsets.
	matchOffsetCMOV = true
)

// genArm64 restricts generation to the subset that the avo arm64 lowering can
// reproduce, and swaps the SSE memmove helpers for scalar ones.
var genArm64 = flag.Bool("arm64gen", false, "generate only the arm64-lowerable subset, with scalar memmove")

func main() {
	flag.Parse()
	Constraint(buildtags.Not("appengine").ToConstraint())
	Constraint(buildtags.Not("noasm").ToConstraint())
	Constraint(buildtags.Term("gc").ToConstraint())
	Constraint(buildtags.Not("purego").ToConstraint())

	o := options{
		bmi1:         false,
		bmi2:         false,
		avx2:         false,
		outputMargin: 17,
		inputMargin:  17,
		skipOutput:   false,
		scalarMove:   *genArm64,
	}

	// 16 bit hash table has too big of a speed impact.
	o.fastOpts = fastOpts{match8: false, fuselits: true, checkRepeats: true, checkBack: true, skipOne: false, incLoop: 4, minSizeLog: 5}
	o.genEncodeBlockAsm("encodeBlockAsm", 15, 6, 6, 8<<20)
	o.genEncodeBlockAsm("encodeBlockAsm2MB", 15, 6, 6, 2<<20)
	o.genEncodeBlockAsm("encodeBlockAsm512K", 14, 6, 6, 512<<10)
	o.fastOpts.incLoop = 3
	o.genEncodeBlockAsm("encodeBlockAsm64K", 13, 5, 6, 64<<10)
	o.genEncodeBlockAsm("encodeBlockAsm16K", 12, 5, 5, 16<<10)
	o.genEncodeBlockAsm("encodeBlockAsm4K", 10, 5, 4, 4<<10)
	o.genEncodeBlockAsm("encodeBlockAsm1K", 9, 4, 4, 1<<10)

	o.fastOpts = fastOpts{match8: true, fuselits: false, checkRepeats: true, checkBack: false, skipOne: false, incLoop: 4, minSizeLog: 3}
	const fastHashBytes = 8
	o.genEncodeBlockAsm("encodeFastBlockAsm", 14, 5, fastHashBytes, 8<<20)
	o.genEncodeBlockAsm("encodeFastBlockAsm2MB", 13, 5, fastHashBytes, 2<<20)
	o.genEncodeBlockAsm("encodeFastBlockAsm512K", 13, 5, fastHashBytes, 512<<10)
	o.genEncodeBlockAsm("encodeFastBlockAsm64K", 12, 4, fastHashBytes, 64<<10)
	o.genEncodeBlockAsm("encodeFastBlockAsm16K", 11, 4, fastHashBytes, 16<<10)
	o.genEncodeBlockAsm("encodeFastBlockAsm4K", 10, 4, fastHashBytes, 4<<10)
	o.genEncodeBlockAsm("encodeFastBlockAsm1K", 9, 3, fastHashBytes, 1<<10)

	o.maxSkip = 100 // Blocks can be long, limit max skipping.
	o.genEncodeBetterBlockAsm("encodeBetterBlockAsm", 17, 14, 8, 7, 8<<20)
	o.genEncodeBetterBlockAsm("encodeBetterBlockAsm2MB", 17, 14, 7, 7, 2<<20)
	o.outputMargin = 11
	o.inputMargin = 8
	o.genEncodeBetterBlockAsm("encodeBetterBlockAsm512K", 16, 13, 7, 7, 512<<10)
	o.maxSkip = 0
	o.genEncodeBetterBlockAsm("encodeBetterBlockAsm64K", 15, 12, 6, 6, 64<<10)
	o.genEncodeBetterBlockAsm("encodeBetterBlockAsm16K", 14, 11, 6, 6, 16<<10)
	o.genEncodeBetterBlockAsm("encodeBetterBlockAsm4K", 12, 10, 5, 6, 4<<10)
	o.genEncodeBetterBlockAsm("encodeBetterBlockAsm1K", 11, 8, 4, 6, 1<<10)

	// Setup B of dictionaries: the classes up to 64K with the options above, as dictBClasses in encode.go.
	b := o
	b.dictB = true
	b.outputMargin, b.inputMargin = 17, 17
	b.fastOpts = fastOpts{match8: false, fuselits: true, checkRepeats: true, checkBack: true, skipOne: false, incLoop: 3, minSizeLog: 5}
	b.genEncodeBlockAsm("encodeBlockDictBAsm64K", 13, 5, 6, 64<<10)
	b.genEncodeBlockAsm("encodeBlockDictBAsm16K", 12, 5, 5, 16<<10)
	b.genEncodeBlockAsm("encodeBlockDictBAsm4K", 10, 5, 4, 4<<10)
	b.genEncodeBlockAsm("encodeBlockDictBAsm1K", 9, 4, 4, 1<<10)
	b.fastOpts = fastOpts{match8: true, fuselits: false, checkRepeats: true, checkBack: false, skipOne: false, incLoop: 4, minSizeLog: 3}
	b.genEncodeBlockAsm("encodeFastBlockDictBAsm64K", 12, 4, fastHashBytes, 64<<10)
	b.genEncodeBlockAsm("encodeFastBlockDictBAsm16K", 11, 4, fastHashBytes, 16<<10)
	b.genEncodeBlockAsm("encodeFastBlockDictBAsm4K", 10, 4, fastHashBytes, 4<<10)
	b.genEncodeBlockAsm("encodeFastBlockDictBAsm1K", 9, 3, fastHashBytes, 1<<10)
	b.outputMargin, b.inputMargin = 11, 8
	b.genEncodeBetterBlockAsm("encodeBetterBlockDictBAsm64K", 15, 12, 6, 6, 64<<10)
	b.genEncodeBetterBlockAsm("encodeBetterBlockDictBAsm16K", 14, 11, 6, 6, 16<<10)
	b.genEncodeBetterBlockAsm("encodeBetterBlockDictBAsm4K", 12, 10, 5, 6, 4<<10)
	b.genEncodeBetterBlockAsm("encodeBetterBlockDictBAsm1K", 11, 8, 4, 6, 1<<10)
	// The same for blocks of type 5 at Fastest and Balanced, which look for entries where fastKeys and betterKeys say.
	b.dictB5 = true
	b.keys = fastKeys
	b.outputMargin, b.inputMargin = 17, 17
	b.fastOpts = fastOpts{match8: false, fuselits: true, checkRepeats: true, checkBack: true, skipOne: false, incLoop: 3, minSizeLog: 5}
	b.genEncodeBlockAsm("encodeBlockDictB5Asm64K", 13, 5, 6, 64<<10)
	b.genEncodeBlockAsm("encodeBlockDictB5Asm16K", 12, 5, 5, 16<<10)
	b.genEncodeBlockAsm("encodeBlockDictB5Asm4K", 10, 5, 4, 4<<10)
	b.genEncodeBlockAsm("encodeBlockDictB5Asm1K", 9, 4, 4, 1<<10)
	b.keys = betterKeys
	b.outputMargin, b.inputMargin = 11, 8
	b.genEncodeBetterBlockAsm("encodeBetterBlockDictB5Asm64K", 15, 12, 6, 6, 64<<10)
	b.genEncodeBetterBlockAsm("encodeBetterBlockDictB5Asm16K", 14, 11, 6, 6, 16<<10)
	b.genEncodeBetterBlockAsm("encodeBetterBlockDictB5Asm4K", 12, 10, 5, 6, 4<<10)
	b.genEncodeBetterBlockAsm("encodeBetterBlockDictB5Asm1K", 11, 8, 4, 6, 1<<10)
	// Blocks of type 5 with setup A: the classes of encodeBlockAsm and encodeBetterBlockAsm from 64K,
	// as dict5Classes in encode_phrase.go.
	a := b
	a.dictB = false
	a.keys = fastKeys
	a.outputMargin, a.inputMargin = 17, 17
	a.fastOpts = fastOpts{match8: false, fuselits: true, checkRepeats: true, checkBack: true, skipOne: false, incLoop: 4, minSizeLog: 5}
	a.genEncodeBlockAsm("encodeBlockDictA5Asm", 15, 6, 6, 8<<20)
	a.genEncodeBlockAsm("encodeBlockDictA5Asm2MB", 15, 6, 6, 2<<20)
	a.genEncodeBlockAsm("encodeBlockDictA5Asm512K", 14, 6, 6, 512<<10)
	a.fastOpts.incLoop = 3
	a.genEncodeBlockAsm("encodeBlockDictA5Asm64K", 13, 5, 6, 64<<10)
	a.keys = betterKeys
	a.maxSkip = 100
	a.genEncodeBetterBlockAsm("encodeBetterBlockDictA5Asm", 17, 14, 8, 7, 8<<20)
	a.genEncodeBetterBlockAsm("encodeBetterBlockDictA5Asm2MB", 17, 14, 7, 7, 2<<20)
	a.outputMargin, a.inputMargin = 11, 8
	a.genEncodeBetterBlockAsm("encodeBetterBlockDictA5Asm512K", 16, 13, 7, 7, 512<<10)
	a.maxSkip = 0
	a.genEncodeBetterBlockAsm("encodeBetterBlockDictA5Asm64K", 15, 12, 6, 6, 64<<10)

	o.maxLen = 8 << 20
	o.maxOffset = 8<<20 - 1
	o.outputMargin = 8
	o.inputMargin = 0
	if !*genArm64 {
		// The block encoders above inline their own copies of these, so arm64
		// needs none of them to encode. Emitting them anyway would collide at
		// link time with the Go definitions in asm_none.go, which arm64 still
		// builds -- amd64 replaces those wholesale via asm_amd64.go, arm64
		// only adds to them.
		o.genEmitLiteral()
		o.genEmitRepeat()
		o.genEmitCopy()
		o.genEmitCopyLits2()
		o.genEmitCopyLits3()
		o.genMatchLen()
	} else {
		// The decoder needs the 16-byte scalar memmove to fit in amd64's
		// register file at all. The encoders above keep the 8-byte form they
		// were measured with. genDecodeBlockAsm sets its own margins per
		// decode loop, so the memmove width is the only option it reads.
		o.wideMove = true
	}
	o.genDecodeBlockAsm("decodeBlockAsm", nil)
	o.genDecodeBlockAsm("decodeBlockDictAsm", &decDict{})
	o.genDecodeBlockAsm("decodeBlockDictBookAsm", &decDict{book: true})
	o.genDecodeBlockAsm("decodeBlockRelocAsm", &decDict{reloc: true})
	o.genDecodeBlockAsm("decodeBlockRelocBookAsm", &decDict{reloc: true, book: true})
	if !*genArm64 {
		// The SIMD block loops need AVX2.
		genSIMD()
	}
	genSIMDEnc()

	// This has quite low impact, so we disable it.
	if false {
		o.maxLen = 8 << 20
		o.inputMargin = 16
		o.outputMargin = 20
		o.ignoreMargins = true
		o.genDecodeBlockAsm("decodeBlockAsmMargins", nil)
		o.ignoreMargins = false
	}

	Generate()
}

const (
	tagLiteral = 0x00
	tagCopy1   = 0x01
	tagCopy2   = 0x02
	tagCopy3   = 0x03
	tagRepeat  = tagLiteral | 4

	maxOffset          = 2<<20 + 65535
	copyLitBits        = 2
	maxCopyLits        = 1<<copyLitBits - 1
	copy3LitsMaxOffset = 1<<(23-copyLitBits) - maxCopyLits
	maxCopy1Offset     = 1024

	minCopy2Offset = 64
	maxCopy2Offset = minCopy2Offset + 65535 // 2MiB
	copy2LitMaxLen = 7 + 4                  // max length
	maxCopy2Lits   = 1 << copyLitBits
	minCopy2Length = 64

	maxCopy3Lits   = 1<<copyLitBits - 1
	minCopy3Offset = 65536         // 2MiB
	maxCopy3Offset = 2<<20 + 65535 // 2MiB
	minCopy3Length = 64
)

func debugval(v Op) {
	value := reg.R15
	MOVQ(v, value)
	INT(Imm(3))
	INT(Imm(3))
}

func debugval32(v Op) {
	value := reg.R15L
	MOVL(v, value)
	INT(Imm(3))
}

var assertCounter int

// assert will insert code if debug is enabled.
// The code should jump to 'ok' is assertion is success.
func assert(fn func(ok LabelRef)) {
	assertOffset(0, fn)
}

func assertOffset(off int, fn func(ok LabelRef)) {
	if debug {
		caller := [100]uintptr{0}
		runtime.Callers(3+off, caller[:])
		frame, _ := runtime.CallersFrames(caller[:]).Next()

		ok := fmt.Sprintf("assert_check_%d_ok_srcline_%d", assertCounter, frame.Line)
		fn(LabelRef(ok))
		// Emit several since delve is imprecise.
		INT(Imm(3))
		INT(Imm(3))
		Label(ok)
		assertCounter++
	}
}

type regTable struct {
	r     reg.Register
	disp  int
	scale uint8
}

func (r regTable) Idx(idx reg.GPVirtual) Mem {
	return Mem{Base: r.r, Index: idx, Scale: r.scale, Disp: r.disp}
}

func (r regTable) LoadIdx(idx, dst reg.GPVirtual) {
	switch r.scale {
	case 1:
		MOVBQZX(Mem{Base: r.r, Index: idx, Scale: r.scale, Disp: r.disp}, dst.As32())
	case 2:
		MOVWLZX(Mem{Base: r.r, Index: idx, Scale: r.scale, Disp: r.disp}, dst.As32())
	case 4:
		MOVL(Mem{Base: r.r, Index: idx, Scale: r.scale, Disp: r.disp}, dst.As32())
	default:
		panic(r.scale)
	}
}

func (r regTable) SaveIdx(val, idx reg.GPVirtual) {
	switch r.scale {
	case 1:
		MOVB(val.As8(), Mem{Base: r.r, Index: idx, Scale: r.scale, Disp: r.disp})
	case 2:
		MOVW(val.As16(), Mem{Base: r.r, Index: idx, Scale: r.scale, Disp: r.disp})
	case 4:
		MOVL(val.As32(), Mem{Base: r.r, Index: idx, Scale: r.scale, Disp: r.disp})
	default:
		panic(r.scale)
	}
}

func reloadTables(param string, tables ...*regTable) {
	r := Load(Param(param), GP64())
	for _, t := range tables {
		t.r = r
	}
}

type options struct {
	bmi1          bool
	bmi2          bool
	skipOutput    bool
	avx2          bool
	maxLen        int
	maxOffset     int
	outputMargin  int // Should be at least 5.
	inputMargin   int
	maxSkip       int
	ignoreMargins bool
	// scalarMove emits the memmove helpers using only general-purpose
	// registers. The SSE forms it replaces are not merely wider: the 32
	// byte/iteration loop in genMemMoveLong leans on x86 preserving CF across
	// DECQ, which no arm64 lowering reproduces.
	scalarMove bool
	// wideMove makes the scalarMove long-copy loop move 16 bytes per step
	// instead of 8. On arm64 that lowers to FMOVQ, which uses the FP/SIMD
	// register file for the move but does no vector arithmetic. Which is
	// faster is a question for the benchmark, not for taste.
	wideMove bool
	// dictB generates the encoders of setup B of dictionaries (dictBClasses in encode.go): their tables hold
	// 32 bit positions of the block, and read-only tables of the content, dt and dts, are probed next to them.
	dictB bool
	// dictB5 makes the encoders write blocks of type 5, with entries of the phrase book (dir and book), which they look for
	// in the phrase table pt where keys says, and for the Balanced levels in pts, keyed as their short table.
	dictB5 bool
	keys   uint8
	fastOpts
}

// The bytes that the content tables of setup B hash, as dictBLong and dictBShort in encode.go.
const (
	dictBLong  = 8
	dictBShort = 4
	// dictMaxContent is MaxDictContentSize, the largest offset into the content before a block.
	dictMaxContent = 128 << 10
)

// dictBShiftL holds the shift of hashes to the slots of the content tables of setup B,
// which all have the length of dt, a power of 2.
var dictBShiftL Mem

// dictBStart computes dictBShiftL from the length of dt.
func dictBStart() {
	dictBShiftL = AllocLocal(8)
	n, shift := GP64(), GP64()
	Load(Param("dt").Len(), n)
	BSRQ(n, n)
	MOVQ(U32(64), shift)
	SUBQ(n, shift)
	MOVQ(shift, dictBShiftL)
}

// dictBProbe loads the content position for val, the bytes at a position of src, from the content table param of
// setup B, hashed on hashBytes, to cand.
func dictBProbe(param string, val reg.GPVirtual, hashBytes int, cand reg.GPVirtual) {
	h, prime, tab := GP64(), GP64(), GP64()
	MOVQ(val, h)
	if hashBytes < 8 {
		SHLQ(U8(64-8*hashBytes), h)
	}
	MOVQ(Imm(hashPrime(hashBytes)), prime)
	IMULQ(prime, h)
	MOVQ(dictBShiftL, reg.RCX)
	SHRQ(reg.CL, h)
	Load(Param(param).Base(), tab)
	MOVL(Mem{Base: tab, Index: h, Scale: 4}, cand.As32())
}

// dictB5 generates the parts of the encoders for blocks of type 5 (dictB5 in options), and of the SIMD parsers that take
// entries: checks of the entries of the phrase book in the slots of the phrase tables (phraseTab, of 8 byte slots),
// the choice between an entry and a copy, and the emitter of entries, as encodeFastBlockDict5, encodeBlockDict5
// and encodeBetterBlockDict5 do with keys.
type dictB5 struct {
	name   string
	labels int
	keys   uint8
	// ents is set when the block has an entry, and idx, n and gain hold the entry of the last check, n 0 for none.
	ents, idx, n, gain Mem
	// offset holds the offset of a match until an entry may replace it, and ll the literals before the last check.
	offset, ll Mem
	// slot holds the slot that a match the search found is checked against, and at its position, or -1.
	// slotS and atS are those of the short table of the Balanced levels, where slot is that of the long one.
	slot, at, slotS, atS Mem
	// With simd, the SIMD parsers check: val holds what the entry of the last check saves, 8n - bits.Len(idx+1),
	// which a check with keep compares, and pos the position of the check.
	simd     bool
	val, pos Mem
	// cidx holds the number of the entry of a check while it compares.
	cidx Mem
}

// Where the parsers look for entries, as phraseKeys in encode_phrase.go.
const (
	keyS0 = 1 << iota
	keyS1
	keyS2
	keyLong
	keyStart
	keyMiss
	keyPostMiss
)

// The keys of the assembly encoders and parsers, the defaults of phraseKeys: MinLZ Fastest and Balanced,
// FastestSIMD and BalancedSIMD.
const (
	fastKeys       = keyS0 | keyS1 | keyS2 | keyMiss | keyPostMiss
	betterKeys     = keyS0 | keyLong | keyMiss
	simdFastKeys   = keyS0 | keyS1 | keyS2 | keyMiss | keyPostMiss
	simdBetterKeys = keyS0 | keyLong | keyMiss
	// simdSuperFastKeys are those of LevelSuperFastSIMD.
	simdSuperFastKeys = keyS0 | keyMiss | keyPostMiss
)

// The values of the entry operations of blocks of type 5 (SPEC_DICT.md 2.5).
const (
	entryFused1 = 25<<3 | tagRepeat
	entry1      = 26<<3 | tagRepeat
	entryFused2 = 27<<3 | tagRepeat
	entry2      = 28<<3 | tagRepeat
)

// newDictB5 returns a dictB5 with keys, and a block without entries.
func newDictB5(name string, keys uint8) *dictB5 {
	b := allocDictB5(name, keys)
	z := GP64()
	XORQ(z, z)
	MOVQ(z, b.ents)
	return b
}

// allocDictB5 returns a dictB5 with its slots, which the caller sets up.
func allocDictB5(name string, keys uint8) *dictB5 {
	b := &dictB5{name: name, keys: keys}
	for _, m := range []*Mem{&b.ents, &b.idx, &b.n, &b.gain, &b.offset, &b.ll, &b.slot, &b.at, &b.slotS, &b.atS, &b.val, &b.pos, &b.cidx} {
		*m = AllocLocal(8)
	}
	return b
}

func (b *dictB5) label(what string) LabelRef {
	b.labels++
	return LabelRef(fmt.Sprintf("dictb5_%s_%d_%s", what, b.labels, b.name))
}

// loadSlot returns slot h of the phrase table param.
func loadSlot(param string, h reg.GPVirtual) reg.GPVirtual {
	p, v := GP64(), GP64()
	Load(Param(param).Base(), p)
	MOVQ(Mem{Base: p, Index: h, Scale: 8}, v)
	return v
}

// check goes to none unless the entry of slot v, a register or a slot in memory, is at src[pos:], as phraseTab.at,
// and with keep, gains more after ll literals than the entry of the last check, if n has one. It leaves the entry
// in idx, n and gain = n - entryCost(ll, idx), and ll in b.ll. It holds few registers at a time:
// the callers have many live.
func (b *dictB5) check(src reg.GPVirtual, pos reg.Register, ll Op, v Op, lenSrc Mem, keep bool, none LabelRef) {
	t := GP64()
	MOVQ(v, t)
	XORQ(Mem{Base: src, Index: pos, Scale: 1}, t)
	SHLQ(U8(16), t)
	TESTQ(t, t)
	JNZ(none)
	// The number is 0xffff less the top 16 bits, and dir has the offset and length of the entry.
	// An empty slot has number 0xffff, whose length is 0.
	e, n := GP64(), GP64()
	{
		idx := GP64()
		MOVQ(v, idx)
		SHRQ(U8(48), idx)
		XORL(U32(0xffff), idx.As32())
		MOVQ(idx, b.cidx)
		Load(Param("dir"), t)
		MOVL(Mem{Base: t, Index: idx, Scale: 4}, e.As32())
	}
	MOVL(e.As32(), n.As32())
	SHRL(U8(24), n.As32())
	CMPL(n.As32(), U8(6))
	JB(none)
	ANDL(U32(1<<24-1), e.As32())
	Load(Param("book").Base(), t)
	ADDQ(t, e)
	long, eq := b.label("check_long"), b.label("check_eq")
	CMPL(n.As32(), U8(8))
	JA(long)
	// The bytes of the entry: (the bytes at pos ^ its first 8) << (64 - 8n) is 0.
	MOVL(n.As32(), reg.ECX)
	SHLL(U8(3), reg.ECX)
	NEGL(reg.ECX)
	ADDL(U8(64), reg.ECX)
	MOVQ(Mem{Base: e}, t)
	XORQ(Mem{Base: src, Index: pos, Scale: 1}, t)
	SHLQ(reg.CL, t)
	TESTQ(t, t)
	JNZ(none)
	JMP(eq)
	Label(string(long))
	{
		// Longer entries must fit src, and match in their first 8 bytes, then in steps of 8, then in their last 8 bytes.
		MOVQ(lenSrc, t)
		SUBQ(pos, t)
		CMPQ(n, t)
		JA(none)
		sp, k := GP64(), GP64()
		LEAQ(Mem{Base: src, Index: pos, Scale: 1}, sp)
		XORL(k.As32(), k.As32())
		loop, tail := b.label("check_loop"), b.label("check_tail")
		Label(string(loop))
		MOVQ(Mem{Base: sp, Index: k, Scale: 1}, t)
		CMPQ(t, Mem{Base: e, Index: k, Scale: 1})
		JNE(none)
		ADDQ(U8(8), k)
		LEAQ(Mem{Base: k, Disp: 8}, t)
		CMPQ(t, n)
		JB(loop)
		Label(string(tail))
		MOVQ(Mem{Base: sp, Index: n, Scale: 1, Disp: -8}, t)
		CMPQ(t, Mem{Base: e, Index: n, Scale: 1, Disp: -8})
		JNE(none)
	}
	Label(string(eq))
	idx := GP64()
	MOVQ(b.cidx, idx)
	g := b.cost(ll, idx)
	NEGQ(g)
	ADDQ(n, g)
	// keep compares the gains, or at the SIMD parsers what the entries save: 8n - bits.Len(idx+1).
	val := g
	if b.simd {
		val = GP64()
		LEAQ(Mem{Base: idx, Disp: 1}, t)
		BSRQ(t, t)
		MOVQ(n, val)
		SHLQ(U8(3), val)
		SUBQ(t, val)
		DECQ(val)
	}
	if keep {
		take := b.label("check_take")
		CMPQ(b.n, U8(0))
		JEQ(take)
		if b.simd {
			CMPQ(val, b.val)
		} else {
			CMPQ(val, b.gain)
		}
		JLE(none)
		Label(string(take))
	}
	MOVQ(idx, b.idx)
	MOVQ(n, b.n)
	MOVQ(g, b.gain)
	if b.simd {
		MOVQ(val, b.val)
	}
	MOVQ(ll, t)
	MOVQ(t, b.ll)
}

// cost returns entryCost(ll, idx).
func (b *dictB5) cost(ll Op, idx reg.GPVirtual) reg.GPVirtual {
	l, c := GP64(), GP64()
	MOVQ(ll, l)
	unfused, cost, lits := b.label("cost_unfused"), b.label("cost"), b.label("cost_lits")
	LEAQ(Mem{Base: l, Disp: -1}, c)
	CMPQ(c, U8(3))
	JA(unfused)
	CMPL(idx.As32(), U32(1<<14))
	JAE(unfused)
	MOVL(U32(2), c.As32())
	CMPL(idx.As32(), U8(64))
	JB(cost)
	MOVL(U32(3), c.As32())
	JMP(cost)
	Label(string(unfused))
	MOVL(U32(2), c.As32())
	CMPL(idx.As32(), U32(256))
	JB(lits)
	INCL(c.As32())
	Label(string(lits))
	b.litSize(l, c, cost)
	Label(string(cost))
	return c
}

// gains goes to none unless the entry of the last check gains: gain > 0.
func (b *dictB5) gains(none LabelRef) {
	CMPQ(b.gain, U8(0))
	JLE(none)
}

// litSize adds the size of the header of ll literals, as emitLiteralSizeN, to c, and goes to end.
// Blocks of up to 64 KiB have at most 3, but the SIMD parsers find entries in larger blocks.
func (b *dictB5) litSize(ll, c reg.GPVirtual, end LabelRef) {
	TESTQ(ll, ll)
	JZ(end)
	INCL(c.As32())
	CMPQ(ll, U8(29))
	JBE(end)
	INCL(c.As32())
	CMPQ(ll, U32(29+256))
	JBE(end)
	INCL(c.As32())
	CMPQ(ll, U32(29+65536))
	JBE(end)
	INCL(c.As32())
	JMP(end)
}

// better goes to copy unless the entry of the last check gains more than a copy of length bytes at offset
// after the literals of the check, as phraseCopyCost counts. A copy of more than 80 bytes always gains more,
// as an entry has at most 64.
func (b *dictB5) better(offset, length reg.Register, copy LabelRef) {
	CMPQ(length, U8(80))
	JA(copy)
	c, ll := GP64(), GP64()
	MOVQ(b.ll, ll)
	size, sized, lits := b.label("copy_size"), b.label("copy_sized"), b.label("copy_lits")
	TESTQ(ll, ll)
	JZ(size)
	CMPQ(ll, U8(4))
	JA(lits)
	CMPQ(offset, U8(64))
	JB(lits)
	CMPQ(offset, U32(maxCopy2Offset))
	JA(LabelRef(string(lits) + "_copy3"))
	// A copy2 with fused literals, and a repeat of type 5 after 11 bytes.
	MOVL(U32(3), c.As32())
	CMPQ(length, U8(11))
	JBE(sized)
	INCL(c.As32())
	CMPQ(length, U8(11+25))
	JBE(sized)
	INCL(c.As32())
	JMP(sized)
	Label(string(lits) + "_copy3")
	CMPQ(ll, U8(3))
	JBE(size)
	Label(string(lits))
	XORL(c.As32(), c.As32())
	b.litSize(ll, c, LabelRef(string(size)+"_add"))
	Label(string(size))
	XORL(c.As32(), c.As32())
	Label(string(size) + "_add")
	// emitCopySize of copies of at most 80 bytes.
	{
		near, two := b.label("copy_near"), b.label("copy_two")
		CMPQ(offset, U32(maxCopy2Offset))
		JBE(near)
		ADDL(U8(4), c.As32())
		CMPQ(length, U8(64))
		JBE(sized)
		INCL(c.As32())
		JMP(sized)
		Label(string(near))
		CMPQ(offset, U32(maxCopy1Offset))
		JA(two)
		ADDL(U8(2), c.As32())
		CMPQ(length, U8(18))
		JBE(sized)
		INCL(c.As32())
		JMP(sized)
		Label(string(two))
		ADDL(U8(3), c.As32())
		CMPQ(length, U8(64))
		JBE(sized)
		INCL(c.As32())
	}
	Label(string(sized))
	// The entry gains more: gain > length - c.
	NEGQ(c)
	ADDQ(length, c)
	CMPQ(b.gain, c)
	JLE(copy)
}

// emitEntry emits the literals src[nextEmit:s] and the entry of the last check, as emitEntry does,
// adds the length of the entry to s, and sets ents.
func (b *dictB5) emitEntry(o options, src, dst, s reg.GPVirtual, nextEmitL Mem) {
	ll, idx, t := GP64(), GP64(), GP64()
	MOVL(s.As32(), ll.As32())
	SUBQ(nextEmitL, ll)
	MOVQ(b.idx, idx)
	unfused, op, done := b.label("entry_unfused"), b.label("entry_op"), b.label("entry_done")
	LEAQ(Mem{Base: ll, Disp: -1}, t)
	CMPQ(t, U8(3))
	JA(unfused)
	CMPL(idx.As32(), U32(1<<14))
	JAE(unfused)
	{
		lits, ne := GP64(), GP64()
		MOVQ(nextEmitL, ne)
		MOVL(Mem{Base: src, Index: ne, Scale: 1}, lits.As32())
		two := b.label("entry_fused2")
		CMPL(idx.As32(), U8(64))
		JAE(two)
		MOVB(U8(entryFused1), Mem{Base: dst})
		// idx | (ll-1)<<6
		SHLL(U8(6), t.As32())
		ORL(idx.As32(), t.As32())
		MOVB(t.As8(), Mem{Base: dst, Disp: 1})
		MOVL(lits.As32(), Mem{Base: dst, Disp: 2})
		LEAQ(Mem{Base: dst, Index: ll, Scale: 1, Disp: 2}, dst)
		JMP(done)
		Label(string(two))
		MOVB(U8(entryFused2), Mem{Base: dst})
		// idx | (ll-1)<<14
		SHLL(U8(14), t.As32())
		ORL(idx.As32(), t.As32())
		MOVW(t.As16(), Mem{Base: dst, Disp: 1})
		MOVL(lits.As32(), Mem{Base: dst, Disp: 3})
		LEAQ(Mem{Base: dst, Index: ll, Scale: 1, Disp: 3}, dst)
		JMP(done)
	}
	Label(string(unfused))
	TESTQ(ll, ll)
	JZ(op)
	{
		litSrc := GP64()
		MOVQ(nextEmitL, litSrc)
		ADDQ(src, litSrc)
		o.emitLiteral(string(op)+"_lits", ll, nil, dst, litSrc, op, true)
	}
	Label(string(op))
	MOVQ(b.idx, idx)
	two := b.label("entry_op2")
	CMPL(idx.As32(), U32(256))
	JAE(two)
	MOVB(U8(entry1), Mem{Base: dst})
	MOVB(idx.As8(), Mem{Base: dst, Disp: 1})
	ADDQ(U8(2), dst)
	JMP(done)
	Label(string(two))
	MOVB(U8(entry2), Mem{Base: dst})
	MOVW(idx.As16(), Mem{Base: dst, Disp: 1})
	ADDQ(U8(3), dst)
	Label(string(done))
	ADDL(b.n, s.As32())
	MOVQ(U32(1), b.ents)
}

// emitRepeatT5 is emitRepeat for blocks of type 5, where a repeat of 26-29 bytes takes two, as emitRepeatT5 does.
func (o options) emitRepeatT5(name string, length, retval, dstBase reg.GPVirtual, end LabelRef) {
	if !o.dictB5 {
		o.emitRepeat(name, length, retval, dstBase, end)
		return
	}
	t := GP32()
	LEAL(Mem{Base: length.As32(), Disp: -26}, t)
	CMPL(t, U8(3))
	JA(LabelRef("repeat_t5_" + name))
	MOVB(U8(21<<3|tagRepeat), Mem{Base: dstBase})
	// The second has length-22 bytes: (length-23)<<3 | tagRepeat.
	LEAL(Mem{Base: length.As32(), Disp: -23}, t)
	SHLL(U8(3), t)
	ORL(U8(tagRepeat), t)
	MOVB(t.As8(), Mem{Base: dstBase, Disp: 1})
	if retval != nil {
		ADDQ(U8(2), retval)
	}
	ADDQ(U8(2), dstBase)
	JMP(end)
	Label("repeat_t5_" + name)
	o.emitRepeat(name, length, retval, dstBase, end)
}

type fastOpts struct {
	// Do 8 byte minimum match
	match8 bool

	// Do fused literals when emitting
	fuselits bool

	// Check for repeats
	checkRepeats bool

	// Extend matches backwards
	checkBack bool

	// Skip checking s+1 when looking for a match.
	skipOne bool

	// Increment loop by this many bytes when match fails.
	incLoop int

	minSizeLog int
}

// genStart sets repeatL to the parameter r0, and returns s = max(s0, 1): without a dictionary
// the first byte can't be a match.
func (o options) genStart(repeatL Mem) reg.GPVirtual {
	r0 := Load(Param("r0"), GP64())
	MOVQ(r0, repeatL)
	s, one := GP32(), GP32()
	s0 := GP64()
	Load(Param("s0"), s0)
	MOVL(s0.As32(), s)
	MOVL(U32(1), one)
	TESTL(s, s)
	CMOVLEQ(one, s)
	return s
}

func (o options) genEncodeBlockAsm(name string, tableBits, skipLog, hashBytes, maxLen int) {
	dstTxt := "dst, "
	if o.skipOutput {
		dstTxt = ""
	}

	offsetBytes := uint8(4)
	if maxLen <= 65536 && !o.dictB {
		offsetBytes = 2
	}

	tableSize := int(offsetBytes) * (1 << tableBits)

	arrPtr := fmt.Sprintf(",tmp *[%d]byte", tableSize)
	tmpDoc := "tmp holds positions of the content, or zeros for s0 = 0."
	if o.dictB {
		arrPtr = fmt.Sprintf(", tmp *[%d]uint32, dt []uint32", 1<<tableBits)
		tmpDoc = "With setup B, tmp is cleared, and dt holds positions of the content: it is probed where tmp has no match."
	}
	if o.dictB5 {
		arrPtr += ", pt []uint64, dir *[65536]uint32, book []byte"
		tmpDoc += " It writes a block of type 5 with entries of the phrase book in book, whose entries dir has," +
			" found in the phrase table pt, and returns its size | 1<<32 if it has entries."
	}
	TEXT(name, 0, "func("+dstTxt+"src []byte"+arrPtr+", s0, r0 int) int")
	Doc(name+" encodes a non-empty src to a guaranteed-large-enough dst.",
		fmt.Sprintf("Maximum input %d bytes.", maxLen),
		"It assumes that the varint-encoded length of the decompressed bytes has already been written.",
		"It encodes src[s0:] after the content of a dictionary, src[:s0], starting with repeat offset r0.",
		tmpDoc, "")
	Pragma("noescape")

	o.maxLen = maxLen
	o.maxOffset = maxLen - 1
	if o.dictB {
		// The block follows up to dictMaxContent bytes of content, which it can copy from.
		o.maxOffset += dictMaxContent
	}
	literalMaxOverhead := maxLitOverheadFor(maxLen)

	lenSrcBasic, err := Param("src").Len().Resolve()
	if err != nil {
		panic(err)
	}
	lenSrcQ := lenSrcBasic.Addr

	var lenDstQ Mem
	if debug && !o.skipOutput {
		lenDstBasic, err := Param("dst").Len().Resolve()
		if err != nil {
			panic(err)
		}
		lenDstQ = lenDstBasic.Addr
	}

	// Bail if we can't compress to at least this.
	dstLimitPtrQ := AllocLocal(8)

	// sLimitL is when to stop looking for offset/length copies.
	sLimitL := AllocLocal(8)

	// nextEmitL keeps track of the point we have emitted to.
	nextEmitL := AllocLocal(8)

	// Repeat stores the last match offset.
	repeatL := AllocLocal(8)

	// nextSTempL keeps nextS while other functions are being called.
	nextSTempL := AllocLocal(8)

	// Load pointer to temp table
	table := regTable{r: Load(Param("tmp"), GP64()), scale: offsetBytes}

	dst := GP64()
	if !o.skipOutput {
		dstBaseBasic, err := Param("dst").Base().Resolve()
		if err != nil {
			panic(err)
		}
		dstBaseQ := dstBaseBasic.Addr
		MOVQ(dstBaseQ, dst)
	} else {
		// Zero dst address
		XORQ(dst, dst)
	}

	srcBaseBasic, err := Param("src").Base().Resolve()
	if err != nil {
		panic(err)
	}
	srcBaseQ := srcBaseBasic.Addr

	match8 := o.match8
	fuselits := o.fuselits
	checkRepeats := o.checkRepeats
	checkBack := o.checkBack
	skipOne := o.skipOne

	{
		// nextEmit is offset n src where the next emitLiteral should start from.
		s0 := Load(Param("s0"), GP64())
		MOVQ(s0, nextEmitL)
		if o.inputMargin < 8 {
			panic(fmt.Sprintf("input marging must be at least 8, was %d", o.inputMargin))
		}
		tmp, tmp2, tmp3 := GP64(), GP64(), GP64()
		MOVQ(lenSrcQ, tmp)
		// sLimitL := len(src) - inputMargin
		LEAQ(Mem{Base: tmp, Disp: -o.inputMargin}, tmp3)

		assert(func(ok LabelRef) {
			CMPQ(tmp3, lenSrcQ)
			JB(ok)
		})

		MOVQ(q(tmp3.As32()), sLimitL)

		// The size limit is of the block after s0.
		SUBQ(s0, tmp)
		LEAQ(Mem{Base: tmp, Disp: -o.outputMargin}, tmp2)
		// dstLimit := (n - outputMargin ) - n>>minSizeLog
		SHRQ(U8(o.minSizeLog), tmp)
		SUBL(tmp.As32(), tmp2.As32()) // tmp2 = tmp2 - tmp

		assert(func(ok LabelRef) {
			// if len(src) > len(src) - len(src)>>5 - outputMargin: ok
			CMPQ(lenSrcQ, tmp2)
			JAE(ok)
		})

		LEAQ(Mem{Base: dst, Index: tmp2, Scale: 1}, tmp2)
		MOVQ(tmp2, dstLimitPtrQ)
	}

	retIdx := 1
	checkDst := func(code int, lits reg.GPVirtual) {
		ok := fmt.Sprintf("dst_size_check_ok_%d", retIdx)
		retIdx++
		// Add literal count...
		if lits != nil {
			tmp := GP64()
			LEAQ(Mem{Base: dst, Index: lits, Scale: 1, Disp: literalMaxOverhead}, tmp)
			CMPQ(tmp, dstLimitPtrQ)
		} else {
			CMPQ(dst, dstLimitPtrQ)
		}
		JB(LabelRef(ok))
		ri, err := ReturnIndex(0).Resolve()
		if err != nil {
			panic(err)
		}
		MOVQ(U32(0), ri.Addr)
		if o.avx2 {
			VZEROUPPER()
		}
		RET()
		Label(ok)
	}

	assertCand := func(c reg.GPVirtual, fn func(cand reg.Register, ok LabelRef)) {
		assertOffset(0, func(ok LabelRef) {
			fn(c.As32(), ok)
		})
	}
	s := o.genStart(repeatL)
	if o.dictB {
		dictBStart()
	}
	var b5 *dictB5
	if o.dictB5 {
		b5 = newDictB5(name, o.keys)
	}

	src := GP64()
	Load(Param("src").Base(), src)

	// Load cv
	Label("search_loop_" + name)
	candidate := GP32()
	{
		assert(func(ok LabelRef) {
			// Check if somebody changed src
			tmp := GP64()
			MOVQ(srcBaseQ, tmp)
			CMPQ(tmp, src)
			JEQ(ok)
		})

		cv := GP64()
		nextS := GP32()
		// nextS := s + (s-nextEmit)>>6 + 4
		if o.maxSkip == 0 {
			tmp := GP64()
			MOVL(s, tmp.As32())            // tmp = s
			SUBQ(nextEmitL, q(tmp.As32())) // tmp = s - nextEmit
			SHRL(U8(skipLog), tmp.As32())  // tmp = (s - nextEmit) >> skipLog
			LEAL(Mem{Base: s, Disp: o.incLoop, Index: tmp, Scale: 1}, nextS)
		} else {
			panic("maxskip not implemented")
		}
		// if nextS > sLimit {goto emitRemainder}
		{
			CMPQ(q(nextS.As32()), sLimitL)
			JAE(LabelRef("emit_remainder_" + name))
		}
		MOVQ(Mem{Base: src, Index: s, Scale: 1}, cv)

		// Check if offset exceeds max
		var ccCounter int
		var minPos reg.GPVirtual
		if o.maxOffset > maxOffset {
			minPos = GP64()
			LEAL(Mem{Base: s, Disp: -maxOffset + 2}, minPos.As32())
		}
		checkCandidate := func(cand reg.GPVirtual, ifok func()) {
			if o.maxOffset <= maxOffset {
				ifok()
				return
			}
			if matchOffsetCMOV {
				// Use CMOV over JLE to avoid a jump.
				// Intel seems to favor this.
				CMPL(cand.As32(), minPos.As32())
				CMOVLLE(minPos.As32(), cand.As32())
				ifok()
			} else {
				skip := fmt.Sprintf("offset_ok_%d_%s", ccCounter, name)
				ccCounter++
				CMPL(cand.As32(), minPos.As32())
				JLE(LabelRef(skip))
				ifok()
				Label(skip)
			}
		}
		assert(func(ok LabelRef) {
			// Check if s is valid (we should have jumped above if not)
			tmp := GP64()
			MOVQ(lenSrcQ, tmp)
			CMPQ(tmp, s.As64())
			JA(ok)
		})
		// move nextS to stack.
		MOVQ(q(nextS.As32()), nextSTempL)

		candidate2 := GP32()
		hasher := hashN(o, hashBytes, tableBits)
		var slot reg.GPVirtual
		// atS is where a match found at s goes: it hands the phrase slot of s to the check of the match.
		atS := LabelRef("candidate_match_")
		if o.dictB5 {
			atS = "candidate_match_at_s_"
		}
		{
			hash0, hash1 := GP64(), GP64()
			MOVQ(cv, hash0)
			hasher.hash(hash0)
			if !skipOne {
				if hashBytes > 7 {
					MOVQ(Mem{Base: src, Index: s, Disp: 1, Scale: 1}, hash1)
				} else {
					MOVQ(cv, hash1)
					SHRQ(U8(8), hash1)
				}
				hasher.hash(hash1)
				assert(func(ok LabelRef) {
					CMPQ(hash1, U32(tableSize))
					JB(ok)
				})
			}
			table.LoadIdx(hash0, candidate)
			assert(func(ok LabelRef) {
				CMPQ(hash0, U32(tableSize))
				JB(ok)
			})
			if o.dictB5 && o.keys&(keyS0|keyMiss) != 0 {
				// The phrase slot of s, next to the candidate.
				slot = loadSlot("pt", hash0)
			}

			// Read both candidates before storing either, matching
			// encodeBlockGo/encodeFastBlockGo. Storing hash0 first creates a
			// store->load dependency (and a hash0==hash1 collision corner case)
			// for a sub-50-byte gain; reading both first is friendlier to OoO.
			if !skipOne {
				table.LoadIdx(hash1, candidate2)
			}
			table.SaveIdx(s, hash0)
			if !skipOne {
				sp1 := GP32()
				LEAL(Mem{Base: s, Disp: 1}, sp1)
				table.SaveIdx(sp1, hash1)
			}
		}

		// Can be moved up if registers are available.
		hash2 := GP64()
		{
			// hash2 := hash6(cv>>16, tableBits)
			// hasher = hash6(tableBits)
			if hashBytes > 6 {
				MOVQ(Mem{Base: src, Index: s, Disp: 2, Scale: 1}, hash2)
			} else {
				MOVQ(cv, hash2)
				SHRQ(U8(16), hash2)
			}
			hasher.hash(hash2)
			assert(func(ok LabelRef) {
				CMPQ(hash2, U32(tableSize))
				JB(ok)
			})
		}

		// En/disable repeat matching.
		if checkRepeats {
			// Check repeat at offset checkRep
			const checkRep = 1
			{
				// rep = s - repeat
				rep := GP32()
				MOVL(s, rep)
				SUBQ(repeatL, q(rep)) // rep = s - repeat

				// if uint32(cv>>(checkRep*8)) == load32(src, s-repeat+checkRep) {
				left, right := GP64(), GP64()
				MOVL(Mem{Base: src, Index: rep, Disp: checkRep, Scale: 1}, right.As32())
				MOVQ(cv, left)
				SHRQ(U8(checkRep*8), left)
				CMPL(left.As32(), right.As32())
				// BAIL, no repeat.
				JNE(LabelRef("no_repeat_found_" + name))
			}
			// base = s + checkRep
			base := GP32()
			LEAL(Mem{Base: s, Disp: checkRep}, base)

			// nextEmit before repeat.
			nextEmit := GP32()
			MOVQ(nextEmitL, q(nextEmit))

			// Extend back
			if checkBack {
				i := GP32()
				MOVL(base, i)
				SUBQ(repeatL, q(i))
				JZ(LabelRef("repeat_extend_back_end_" + name))

				Label("repeat_extend_back_loop_" + name)
				// if base <= nextemit {exit}
				CMPL(base.As32(), nextEmit)
				JBE(LabelRef("repeat_extend_back_end_" + name))
				// if src[i-1] == src[base-1]
				tmp, tmp2 := GP64(), GP64()
				MOVB(Mem{Base: src, Index: i, Scale: 1, Disp: -1}, tmp.As8())
				MOVB(Mem{Base: src, Index: base, Scale: 1, Disp: -1}, tmp2.As8())
				CMPB(tmp.As8(), tmp2.As8())
				JNE(LabelRef("repeat_extend_back_end_" + name))
				LEAL(Mem{Base: base, Disp: -1}, base)
				DECL(i)
				JNZ(LabelRef("repeat_extend_back_loop_" + name))
			}
			Label("repeat_extend_back_end_" + name)

			litLen, nextEmit := GP64(), GP64()
			MOVL(base.As32(), litLen.As32())
			MOVQ(nextEmitL, q(nextEmit.As32()))
			SUBL(nextEmit.As32(), litLen.As32())
			checkDst(0, litLen)
			// After a match, the repeat can't extend back to nextEmit, as the match would have been longer.
			// A block after the content of a dictionary can start with the repeat.
			TESTL(litLen.As32(), litLen.As32())
			JZ(LabelRef("repeat_emit_lits_end_" + name))

			// Base is now at start. Emit until base.
			// d += emitLiteral(dst[d:], src[nextEmit:base])
			litSrc := GP64()
			LEAQ(Mem{Base: src, Index: nextEmit, Scale: 1}, litSrc)
			o.emitLiteral("repeat_emit_lits_"+name, litLen, nil, dst, litSrc, LabelRef("repeat_emit_lits_end_"+name), true)
			Label("repeat_emit_lits_end_" + name)

			// Extend forward
			{
				// s += 4 + checkRep
				ADDL(U8(4+checkRep), s)

				if true {
					// candidate := s - repeat + 4 + checkRep
					MOVL(s, candidate)
					SUBQ(repeatL, q(candidate)) // candidate = s - repeat

					// srcLeft = len(src) - s
					srcLeft := GP64()
					MOVQ(lenSrcQ, srcLeft)
					SUBL(s, srcLeft.As32())
					assert(func(ok LabelRef) {
						// if srcleft < maxint32: ok
						CMPQ(srcLeft, U32(0x7fffffff))
						JB(ok)
					})
					// Forward address
					forwardStart := GP64()
					LEAQ(Mem{Base: src, Index: s, Scale: 1}, forwardStart)
					// End address
					backStart := GP64()
					LEAQ(Mem{Base: src, Index: candidate, Scale: 1}, backStart)

					length := o.matchLen("repeat_extend_"+name, forwardStart, backStart, srcLeft, nil, LabelRef("repeat_extend_forward_end_"+name))
					forwardStart, backStart, srcLeft = nil, nil, nil
					PCALIGN(Imm(16))
					Label("repeat_extend_forward_end_" + name)
					// s+= length
					ADDL(length.As32(), s)
				}
			}
			// Emit
			{
				// length = s-base
				length := GP32()
				MOVL(s, length)
				SUBL(base.As32(), length) // length = s - base

				offsetVal := GP32()
				MOVQ(repeatL, q(offsetVal))

				// Emit as repeat...
				o.emitRepeatT5("match_repeat_"+name, length, nil, dst, LabelRef("repeat_end_emit_"+name))

				Label("repeat_end_emit_" + name)
				// Store new dst and nextEmit
				MOVQ(q(s), nextEmitL)
			}
			if false {
				// if s >= sLimit is picked up on next loop.
				CMPQ(q(s.As32()), sLimitL)
				JAE(LabelRef("emit_remainder_" + name))
			}
			JMP(LabelRef("search_loop_" + name))
		}
		Label("no_repeat_found_" + name)
		{
			// Check candidates are ok. All must be < s and < len(src)
			assertCand(candidate, func(cand reg.Register, ok LabelRef) {
				tmp := GP64()
				MOVQ(lenSrcQ, tmp)
				CMPL(tmp.As32(), cand)
				JA(ok)
			})
			assertCand(candidate, func(cand reg.Register, ok LabelRef) {
				CMPL(s, cand)
				JA(ok)
			})
			if !skipOne {
				assertCand(candidate2, func(cand reg.Register, ok LabelRef) {
					tmp := GP64()
					MOVQ(lenSrcQ, tmp)
					CMPL(tmp.As32(), cand)
					JA(ok)
				})
				assertCand(candidate2, func(cand reg.Register, ok LabelRef) {
					CMPL(s, cand)
					// Candidate2 is at s+1, so s is ok.
					JAE(ok)
				})
			}

			checkCandidate(candidate, func() {
				if match8 {
					CMPQ(Mem{Base: src, Index: candidate, Scale: 1}, cv.As64()) // <<-- Hot
				} else {
					CMPL(Mem{Base: src, Index: candidate, Scale: 1}, cv.As32()) // <<-- Hot
				}
				JEQ(atS + LabelRef(name))
			})

			tmp := GP32()
			// cv >>= 8
			if !skipOne {
				if hashBytes > 7 {
					MOVQ(Mem{Base: src, Index: s, Disp: 1, Scale: 1}, cv)
				} else {
					SHRQ(U8(8), cv)
				}
			}

			// candidate = int(table[hash2]) - load early.
			table.LoadIdx(hash2, candidate)
			assert(func(ok LabelRef) {
				tmp := GP64()
				MOVQ(lenSrcQ, tmp)
				CMPL(tmp.As32(), candidate)
				JA(ok)
			})
			assertCand(candidate, func(cand reg.Register, ok LabelRef) {
				// We may get s and s+1
				tmp := GP32()
				LEAL(Mem{Base: s, Disp: 2}, tmp)
				CMPL(tmp, cand)
				JA(ok)
			})

			LEAL(Mem{Base: s, Disp: 2}, tmp)

			// if uint32(cv>>8) == load32(src, candidate2)
			if !skipOne {
				checkCandidate(candidate2, func() {
					if match8 {
						CMPQ(Mem{Base: src, Index: candidate2, Scale: 1}, cv.As64())
					} else {
						CMPL(Mem{Base: src, Index: candidate2, Scale: 1}, cv.As32())
					}
					JEQ(LabelRef("candidate2_match_" + name))
				})
			}

			// table[hash2] = uint32(s + 2)
			table.SaveIdx(tmp, hash2)

			// cv >>= 8 (>> 16 total)
			if hashBytes > 6 {
				MOVQ(Mem{Base: src, Index: s, Disp: 2, Scale: 1}, cv)
			} else {
				if skipOne {
					SHRQ(U8(16), cv)
				} else {
					SHRQ(U8(8), cv)
				}
			}

			// if uint32(cv>>16) == load32(src, candidate)
			checkCandidate(candidate, func() {
				if match8 {
					CMPQ(Mem{Base: src, Index: candidate, Scale: 1}, cv.As64())
				} else {
					CMPL(Mem{Base: src, Index: candidate, Scale: 1}, cv.As32())
				}
				JEQ(LabelRef("candidate3_match_" + name))
			})

			if o.dictB {
				// The content at s and s+1.
				x := GP64()
				for i, l := range []LabelRef{atS, "dict_candidate2_match_"} {
					MOVQ(Mem{Base: src, Index: s, Scale: 1, Disp: i}, x)
					dictBProbe("dt", x, dictBLong, candidate)
					if match8 {
						CMPQ(Mem{Base: src, Index: candidate, Scale: 1}, x)
					} else {
						CMPL(Mem{Base: src, Index: candidate, Scale: 1}, x.As32())
					}
					JEQ(l + LabelRef(name))
				}
			}
			if o.dictB5 && o.keys&keyMiss != 0 {
				// The entry of the slot of s, if it gains.
				none := LabelRef("dict_search_none_" + name)
				ll := GP64()
				MOVL(s, ll.As32())
				SUBQ(nextEmitL, ll)
				b5.check(src, q(s), ll, slot, lenSrcQ, false, none)
				b5.gains(none)
				JMP(LabelRef("dict_entry_" + name))
				Label(string(none))
			}

			// No match found, next loop
			// s = nextS
			MOVQ(nextSTempL, q(s))
			JMP(LabelRef("search_loop_" + name))

			if o.dictB5 {
				// A match found at s takes its slot, and other matches the slot of their start, or none.
				Label("candidate_match_at_s_" + name)
				if slot != nil {
					MOVQ(slot, b5.slot)
					MOVQ(q(s), b5.at)
				} else {
					MOVQ(I32(-1), b5.at)
				}
				JMP(LabelRef("candidate_match_" + name))
			}
			// at sets the slot of a match found at s, as keys says.
			at := func(key uint8) {
				if !o.dictB5 {
					return
				}
				if o.keys&key == 0 {
					MOVQ(I32(-1), b5.at)
					return
				}
				h := GP64()
				MOVQ(Mem{Base: src, Index: s, Scale: 1}, h)
				hasher.hash(h)
				MOVQ(loadSlot("pt", h), b5.slot)
				MOVQ(q(s), b5.at)
			}

			// Matches candidate at s + 2 (3rd check)
			Label("candidate3_match_" + name)
			ADDL(U8(2), s)
			at(keyS2)
			JMP(LabelRef("candidate_match_" + name))

			if o.dictB {
				Label("dict_candidate2_match_" + name)
				INCL(s)
				at(keyS1)
				JMP(LabelRef("candidate_match_" + name))
			}

			// Match at s + 1 (we calculated the hash, lets store it)
			Label("candidate2_match_" + name)
			// table[hash2] = uint32(s + 2)
			table.SaveIdx(tmp, hash2)
			// s++
			INCL(s)
			MOVL(candidate2, candidate)
			at(keyS1)
		}
	}

	Label("candidate_match_" + name)
	// We have a match at 's' with src offset in "candidate" that matches at least 4 bytes.
	// Extend backwards
	if checkBack {
		ne := GP32()
		MOVQ(nextEmitL, q(ne))
		TESTL(candidate, candidate)
		JZ(LabelRef("match_extend_back_end_" + name))

		// candidate is tested when decremented, so we loop back here.
		Label("match_extend_back_loop_" + name)
		// if s <= nextEmit {exit}
		CMPL(s, ne)
		JBE(LabelRef("match_extend_back_end_" + name))
		// if src[candidate-1] == src[s-1]
		tmp, tmp2 := GP64(), GP64()
		MOVB(Mem{Base: src, Index: candidate, Scale: 1, Disp: -1}, tmp.As8())
		MOVB(Mem{Base: src, Index: s, Scale: 1, Disp: -1}, tmp2.As8())
		CMPB(tmp.As8(), tmp2.As8())
		JNE(LabelRef("match_extend_back_end_" + name))
		LEAL(Mem{Base: s, Disp: -1}, s)
		DECL(candidate)
		JZ(LabelRef("match_extend_back_end_" + name))
		JMP(LabelRef("match_extend_back_loop_" + name))
	}
	Label("match_extend_back_end_" + name)

	// Bail if we exceed the maximum size.
	checkDst(0, nil)
	Label("match_dst_size_check_" + name)

	cv := GP64()
	// Label("match_nolit_loop_" + name)
	base := GP32()
	MOVL(s, base.As32())
	// Update repeat
	{
		// repeat = base - candidate
		repeatVal := GP64().As32()
		MOVL(s, repeatVal)
		SUBL(candidate, repeatVal)
		if o.dictB5 {
			// Not the repeat until no entry replaces the match.
			MOVQ(q(repeatVal), b5.offset)
		} else {
			MOVQ(q(repeatVal), repeatL)
		}
	}
	// s+=4, candidate+=4
	if match8 {
		ADDL(U8(8), s)
		ADDL(U8(8), candidate)
	} else {
		ADDL(U8(4), s)
		ADDL(U8(4), candidate)
	}

	// Extend the 4/8-byte match as long as possible and emit copy.
	{
		assert(func(ok LabelRef) {
			// s must be > candidate cannot be equal.
			CMPL(s, candidate)
			JA(ok)
		})
		// srcLeft = len(src) - s
		srcLeft := GP64()
		MOVQ(lenSrcQ, srcLeft)
		SUBL(s, srcLeft.As32())
		assert(func(ok LabelRef) {
			// srcleft should never underflow.
			JNC(ok)
		})

		a, b := GP64(), GP64()
		LEAQ(Mem{Base: src, Index: s, Scale: 1}, a)
		LEAQ(Mem{Base: src, Index: candidate, Scale: 1}, b)
		length := o.matchLen("match_nolit_"+name,
			a, b,
			srcLeft,
			nil,
			LabelRef("match_nolit_end_"+name),
		)
		PCALIGN(Imm(16))
		Label("match_nolit_end_" + name)
		assert(func(ok LabelRef) {
			// Should never exceed max block size...
			CMPL(length.As32(), U32(8<<20))
			JB(ok)
		})
		a, b, srcLeft = nil, nil, nil

		// s += length (length is destroyed, use it now)
		ADDL(length.As32(), s)
		if match8 {
			ADDL(U8(8), length.As32()) // length += 8
		} else {
			ADDL(U8(4), length.As32()) // length += 4
		}
		if o.dictB5 {
			// The entry of the slot of the match, if it starts where the search found it, replaces the match where it gains more.
			copy := LabelRef("dict_match_copy_" + name)
			CMPQ(b5.at, q(base))
			JNE(copy)
			ll := GP64()
			MOVL(base, ll.As32())
			SUBQ(nextEmitL, ll)
			b5.check(src, q(base), ll, b5.slot, lenSrcQ, false, copy)
			off := GP64()
			MOVQ(b5.offset, off)
			b5.better(off, q(length), copy)
			MOVL(base, s)
			JMP(LabelRef("dict_entry_" + name))
			Label(string(copy))
			off = GP64()
			MOVQ(b5.offset, off)
			MOVQ(off, repeatL)
		}

		// Load offset from repeat value.
		offset := GP64()
		MOVQ(repeatL, q(offset.As32()))
		// Emit lits
		{
			litLen, nextEmit := GP64(), GP64()
			MOVQ(nextEmitL, q(nextEmit.As32()))
			MOVL(base, litLen.As32())
			MOVQ(q(s), nextEmitL) // nextEmit = s
			SUBL(nextEmit.As32(), litLen.As32())
			JZ(LabelRef("match_nolits_copy_" + name))
			litSrc := GP64()
			LEAQ(Mem{Base: src, Index: nextEmit, Scale: 1}, litSrc)
			if fuselits {
				CMPL(litLen.As32(), U8(3))
				JA(LabelRef("match_emit_lits_copy_" + name))
				CMPL(offset.As32(), U8(64))
				JB(LabelRef("match_emit_lits_copy_" + name))

				saveLits := GP64()
				// Save literals.
				// We can always read 4 bytes, since we have a match afterwards.
				if !o.skipOutput {
					MOVL(Mem{Base: litSrc}, saveLits.As32())
				}
				if o.maxOffset > maxCopy2Offset {
					CMPL(offset.As32(), U32(maxCopy2Offset))
					JBE(LabelRef("match_emit_copy2lits_" + name))
					o.emitCopy3("match_emit_lits_"+name, length, offset, nil, dst, litLen, LabelRef("match_emit_copy_lits"+name))
					Label("match_emit_copy_lits" + name)
					if !o.skipOutput {
						MOVL(saveLits.As32(), Mem{Base: dst})
					}
					ADDQ(litLen.As64(), dst) // dst += litLen
					JMP(LabelRef("match_nolit_emitcopy_end_" + name))
				}

				Label("match_emit_copy2lits_" + name)
				remain := o.emitCopy2WithLits("match_emit_lits_copy2_"+name, length, offset, litLen, nil, dst)
				// After copy2+lits, emit lits and repeat if needed.
				Label("match_emit_copy2_lits" + name)
				if !o.skipOutput {
					MOVL(saveLits.As32(), Mem{Base: dst})
				}
				ADDQ(litLen.As64(), dst) // dst += litLen
				TESTL(remain.As32(), remain.As32())
				JZ(LabelRef("match_nolit_emitcopy_end_" + name))
				o.emitRepeatT5("match_emit_repeat_copy2_"+name, remain, nil, dst, LabelRef("match_nolit_emitcopy_end_"+name))
				// Jumps to copy end...
			}
			Label("match_emit_lits_copy_" + name)
			checkDst(0, litLen)
			o.emitLiteral("match_emit_"+name, litLen, nil, dst, litSrc, LabelRef("match_nolits_copy_"+name), true)
		}

		PCALIGN(Imm(16))
		Label("match_nolits_copy_" + name)
		o.emitCopy("match_nolit_"+name, length, offset, nil, dst, LabelRef("match_nolit_emitcopy_end_"+name))
		Label("match_nolit_emitcopy_end_" + name)

		// if s >= sLimit { end }
		{
			CMPQ(q(s.As32()), sLimitL)
			JAE(LabelRef("emit_remainder_" + name))
		}
		// Start load s-2 as early as possible...
		MOVQ(Mem{Base: src, Index: s, Scale: 1, Disp: -2}, cv)
		// Bail if we exceed the maximum size.
		{
			CMPQ(dst, dstLimitPtrQ)
			JB(LabelRef("match_nolit_dst_ok_" + name))
			ri, err := ReturnIndex(0).Resolve()
			if err != nil {
				panic(err)
			}
			MOVQ(U32(0), ri.Addr)
			if o.avx2 {
				VZEROUPPER()
			}
			RET()
			Label("match_nolit_dst_ok_" + name)
		}

		// cv must be set to value at s-2 before arriving here
		// Check for an immediate match, otherwise start search at s+1
		// Index s-2
		hasher := hashN(o, hashBytes, tableBits)
		hash0, hash1 := GP64(), GP64()
		MOVQ(cv, hash0) // src[s-2]
		if hashBytes > 6 || match8 {
			MOVQ(Mem{Base: src, Index: s, Disp: 0, Scale: 1}, cv)
		} else {
			SHRQ(U8(16), cv)
		}
		MOVQ(cv, hash1) // src[s]
		hasher.hash(hash0)
		hasher.hash(hash1)

		sm2 := GP32() // s - 2
		LEAL(Mem{Base: s, Disp: -2}, sm2)
		assert(func(ok LabelRef) {
			CMPQ(hash0, U32(tableSize))
			JB(ok)
		})
		assert(func(ok LabelRef) {
			CMPQ(hash1, U32(tableSize))
			JB(ok)
		})

		table.LoadIdx(hash1, candidate)
		var slot2 reg.GPVirtual
		if o.dictB5 && o.keys&(keyS0|keyPostMiss) != 0 {
			slot2 = loadSlot("pt", hash1)
		}
		// postMiss is where the loop goes without a match.
		postMiss := LabelRef("search_loop_" + name)
		if o.dictB5 && o.keys&keyPostMiss != 0 {
			postMiss = LabelRef("dict_post_miss_" + name)
		}
		table.SaveIdx(sm2, hash0)
		table.SaveIdx(s, hash1)
		MOVL(s, base.As32())
		INCL(s) // Note s = s + 1 for a while

		if o.maxOffset > maxOffset {
			// Check if offset exceeds max. minPos = base - maxOffset underflows
			// negative for base < maxOffset (the first ~maxOffset bytes of every
			// block), so this MUST be a signed compare (JG), matching the search
			// loop's signed CMOVLLE. JA (unsigned) treated the negative minPos as a
			// huge value and rejected every near-offset immediate match in the
			// block's first ~2MB, emitting literals instead.
			minPos := GP64()
			LEAL(Mem{Base: base, Disp: -maxOffset}, minPos.As32())
			CMPL(candidate.As32(), minPos.As32())
			JG(LabelRef("match_nolit_len_ok" + name))
			JMP(postMiss)
			Label("match_nolit_len_ok" + name)
		}
		if match8 {
			CMPQ(Mem{Base: src, Index: candidate, Scale: 1}, cv.As64())
		} else {
			CMPL(Mem{Base: src, Index: candidate, Scale: 1}, cv.As32())
		}
		if o.dictB {
			// The content at base. cv may hold fewer bytes than the content hashes.
			JEQ(LabelRef("match_nolit_found_" + name))
			x := GP64()
			MOVQ(Mem{Base: src, Index: base, Scale: 1}, x)
			dictBProbe("dt", x, dictBLong, candidate)
			if match8 {
				CMPQ(Mem{Base: src, Index: candidate, Scale: 1}, x)
			} else {
				CMPL(Mem{Base: src, Index: candidate, Scale: 1}, x.As32())
			}
			JNE(postMiss)
			Label("match_nolit_found_" + name)
		} else {
			JNE(postMiss) // << -- Hot
		}
		if o.dictB5 && o.keys&keyS0 != 0 {
			MOVQ(slot2, b5.slot)
		}
		// Prepare for emit
		// Update repeat
		{
			// repeat = base - candidate
			repeatVal := GP64().As32()
			MOVL(base.As32(), repeatVal)
			SUBL(candidate, repeatVal)
			if o.dictB5 {
				MOVQ(q(repeatVal), b5.offset)
			} else {
				MOVQ(q(repeatVal), repeatL)
			}
		}
		// s+=4, candidate+=4
		checkDst(0, nil)
		if match8 {
			ADDL(U8(7), s)
			ADDL(U8(8), candidate)
		} else {
			ADDL(U8(3), s)
			ADDL(U8(4), candidate)
		}
		{
			// Extend the 4-byte match as long as possible and emit copy.
			assertCand(candidate, func(cand reg.Register, ok LabelRef) {
				// s must be > candidate cannot be equal.
				CMPL(s, cand)
				JA(ok)
			})
			// srcLeft = len(src) - s
			srcLeft := GP64()
			MOVQ(lenSrcQ, srcLeft)
			SUBL(s, srcLeft.As32())
			assert(func(ok LabelRef) {
				// srcleft should never underflow.
				JNC(ok)
			})

			a, b := GP64(), GP64()
			LEAQ(Mem{Base: src, Index: s, Scale: 1}, a)
			LEAQ(Mem{Base: src, Index: candidate, Scale: 1}, b)
			length := o.matchLen("match_nolit2_"+name,
				a, b,
				srcLeft,
				length,
				LabelRef("match_nolit2_end_"+name),
			)
			PCALIGN(Imm(16))
			Label("match_nolit2_end_" + name)
			assert(func(ok LabelRef) {
				// Should never exceed max block size...
				CMPL(length.As32(), U32(8<<20))
				JB(ok)
			})

			// s += length (length is destroyed, use it now)
			ADDL(length.As32(), s)
			if match8 {
				ADDL(U8(8), length.As32()) // length += 8
			} else {
				ADDL(U8(4), length.As32()) // length += 4
			}
			if o.dictB5 {
				if o.keys&keyS0 != 0 {
					// The entry of the slot of base replaces the match where it gains more. No literals precede it.
					copy := LabelRef("dict_post_copy_" + name)
					ll := GP64()
					XORQ(ll, ll)
					b5.check(src, q(base), ll, b5.slot, lenSrcQ, false, copy)
					off := GP64()
					MOVQ(b5.offset, off)
					b5.better(off, q(length), copy)
					MOVL(base, s)
					JMP(LabelRef("dict_entry_" + name))
					Label(string(copy))
				}
				// The match is the copy: its offset is the repeat.
				off := GP64()
				MOVQ(b5.offset, off)
				MOVQ(off, repeatL)
			}
			MOVQ(q(s), nextEmitL) // nextEmit = s
		}
		// Load offset from repeat value.
		MOVQ(repeatL, q(offset.As32()))
		JMP(LabelRef("match_nolits_copy_" + name))

		if o.dictB5 && o.keys&keyPostMiss != 0 {
			// The entry of the slot of base, if it gains.
			Label(string(postMiss))
			ll := GP64()
			XORQ(ll, ll)
			b5.check(src, q(base), ll, slot2, lenSrcQ, false, LabelRef("search_loop_"+name))
			b5.gains(LabelRef("search_loop_" + name))
			MOVL(base, s)
			JMP(LabelRef("dict_entry_" + name))
		}
	}

	if o.dictB5 {
		// An entry at s, with the literals before it.
		Label("dict_entry_" + name)
		ll := GP64()
		MOVL(s, ll.As32())
		SUBQ(nextEmitL, ll)
		checkDst(0, ll)
		b5.emitEntry(o, src, dst, s, nextEmitL)
		MOVQ(q(s), nextEmitL)
		JMP(LabelRef("match_nolit_emitcopy_end_" + name))
	}

	Label("emit_remainder_" + name)
	// Bail if we exceed the maximum size.
	// if d+len(src)-nextEmitL > dstLimitPtrQ {	return 0
	{
		// remain = len(src) - nextEmit
		remain := GP64()
		nextEmit := GP64()
		MOVQ(lenSrcQ, remain)
		MOVQ(nextEmitL, q(nextEmit.As32()))
		SUBL(nextEmit.As32(), remain.As32())
		JZ(LabelRef("emit_remainder_end_" + name))
		litSrc := GP64()
		LEAQ(Mem{Base: src, Index: nextEmit, Scale: 1}, litSrc)

		checkDst(0, remain)

		// Emit final literals.
		// Since we may be at the end of source,
		// we cannot have input margin.
		x := o.inputMargin
		o.inputMargin = 0
		o.emitLiteral("emit_remainder_"+name, remain, nil, dst, litSrc, LabelRef("emit_remainder_end_"+name), true)
		Label("emit_remainder_end_" + name)
		o.inputMargin = x
		// Assert size is < limit
		assert(func(ok LabelRef) {
			// if dstBaseQ <  dstLimitPtrQ: ok
			CMPQ(dst, dstLimitPtrQ)
			JB(ok)
		})
	}

	// length := start - base (ptr arithmetic)
	length := GP64()
	if !o.skipOutput {
		base := Load(Param("dst").Base(), GP64())
		MOVQ(dst, length)
		SUBQ(base, length)
	} else {
		length = dst
	}

	// Assert size is < len(src)
	assert(func(ok LabelRef) {
		// if len(src) >= length: ok
		CMPQ(lenSrcQ, length)
		JAE(ok)
	})
	// Assert size is < len(dst)
	if !o.skipOutput {
		assert(func(ok LabelRef) {
			// if len(dst) >= length: ok
			CMPQ(lenDstQ, length)
			JAE(ok)
		})
	}
	if o.avx2 {
		VZEROUPPER()
	}
	if o.dictB5 {
		ents := GP64()
		MOVQ(b5.ents, ents)
		SHLQ(U8(32), ents)
		ORQ(ents, length)
	}
	Store(length, ReturnIndex(0))
	RET()
}

// maxLitOverheadFor returns the largest literal header emitLiteral writes
// for literals of up to n bytes.
func maxLitOverheadFor(n int) int {
	switch {
	case n == 0:
		return 0
	case n < 30:
		return 1
	case n < 30+1<<8:
		return 2
	case n < 30+1<<16:
		return 3
	}
	return 4
}

func (o options) genEncodeBetterBlockAsm(name string, lTableBits, sTableBits, skipLog, lHashBytes, maxLen int) {
	offsetBytes := uint8(4)
	if maxLen <= 65536 && !o.dictB {
		offsetBytes = 2
	}
	lTableSize := int(offsetBytes) * (1 << lTableBits)
	sTableSize := int(offsetBytes) * (1 << sTableBits)
	tableSize := lTableSize + sTableSize

	arrPtr := fmt.Sprintf(", tmp *[%d]byte", tableSize)
	tmpDoc := "tmp holds positions of the content, or zeros for s0 = 0."
	if o.dictB {
		arrPtr = fmt.Sprintf(", tmp *[%d]uint32, dt, dts []uint32", 1<<lTableBits+1<<sTableBits)
		tmpDoc = "With setup B, tmp is cleared, and dt and dts hold positions of the content, hashed as its long and short table."
	}
	if o.dictB5 {
		arrPtr += ", pt, pts []uint64, dir *[65536]uint32, book []byte"
		tmpDoc += " It writes a block of type 5 with entries of the phrase book in book, whose entries dir has," +
			" found in the phrase tables pt and pts, keyed as the long and the short table," +
			" and returns its size | 1<<32 if it has entries."
	}

	TEXT(name, 0, "func(dst, src []byte"+arrPtr+", s0, r0 int) int")
	Doc(name+" encodes a non-empty src to a guaranteed-large-enough dst.",
		fmt.Sprintf("Maximum input %d bytes.", maxLen),
		"It assumes that the varint-encoded length of the decompressed bytes has already been written.",
		"It encodes src[s0:] after the content of a dictionary, src[:s0], starting with repeat offset r0.",
		tmpDoc, "")
	Pragma("noescape")

	if lHashBytes > 7 || lHashBytes <= 4 {
		panic("lHashBytes must be <= 7 and >4")
	}
	literalMaxOverhead := maxLitOverheadFor(maxLen)

	const sHashBytes = 4
	o.maxLen = maxLen
	o.maxOffset = maxLen - 1
	if o.dictB {
		// The block follows up to dictMaxContent bytes of content, which it can copy from.
		o.maxOffset += dictMaxContent
	}

	lenSrcBasic, err := Param("src").Len().Resolve()
	if err != nil {
		panic(err)
	}
	lenSrcQ := lenSrcBasic.Addr

	lenDstBasic, err := Param("dst").Len().Resolve()
	if err != nil {
		panic(err)
	}
	lenDstQ := lenDstBasic.Addr

	// Bail if we can't compress to at least this.
	dstLimitPtrQ := AllocLocal(8)

	// sLimitL is when to stop looking for offset/length copies.
	sLimitL := AllocLocal(8)

	// nextEmitL keeps track of the point we have emitted to.
	nextEmitL := AllocLocal(8)

	// Repeat stores the last match offset.
	repeatL := AllocLocal(8)

	// nextSTempL keeps nextS while other functions are being called.
	nextSTempL := AllocLocal(8)

	// lTab must be before sTab.
	table := Load(Param("tmp"), GP64())
	lTab := regTable{r: table, scale: offsetBytes}
	sTab := regTable{r: table, disp: lTableSize, scale: offsetBytes}

	dst := GP64()
	{
		dstBaseBasic, err := Param("dst").Base().Resolve()
		if err != nil {
			panic(err)
		}
		dstBaseQ := dstBaseBasic.Addr
		MOVQ(dstBaseQ, dst)
	}

	srcBaseBasic, err := Param("src").Base().Resolve()
	if err != nil {
		panic(err)
	}
	srcBaseQ := srcBaseBasic.Addr

	{
		// nextEmit is offset n src where the next emitLiteral should start from.
		s0 := Load(Param("s0"), GP64())
		MOVQ(s0, nextEmitL)
		if o.inputMargin < 8 {
			panic(fmt.Sprintf("input margin must be at least 8, was %d", o.inputMargin))
		}

		tmp, tmp2, tmp3 := GP64(), GP64(), GP64()
		MOVQ(lenSrcQ, tmp)
		// sLimitL := len(src) - inputMargin
		LEAQ(Mem{Base: tmp, Disp: -o.inputMargin}, tmp3)

		assert(func(ok LabelRef) {
			CMPQ(tmp3, lenSrcQ)
			JB(ok)
		})

		MOVQ(q(tmp3.As32()), sLimitL)

		// The size limit is of the block after s0.
		SUBQ(s0, tmp)
		LEAQ(Mem{Base: tmp, Disp: -o.outputMargin}, tmp2)
		// dstLimit := (n - outputMargin) - n>>5
		SHRQ(U8(5), tmp)
		SUBL(tmp.As32(), tmp2.As32()) // tmp2 = tmp2 - tmp

		assert(func(ok LabelRef) {
			// if len(src) > len(src) - len(src)>>5 - 5: ok
			CMPQ(lenSrcQ, tmp2)
			JAE(ok)
		})

		LEAQ(Mem{Base: dst, Index: tmp2, Scale: 1}, tmp2)
		MOVQ(tmp2, dstLimitPtrQ)
	}

	s := o.genStart(repeatL)
	if o.dictB {
		dictBStart()
	}
	var b5 *dictB5
	if o.dictB5 {
		b5 = newDictB5(name, o.keys)
	}

	src := GP64()
	Load(Param("src").Base(), src)

	// Load cv
	PCALIGN(Imm(16))
	Label("search_loop_" + name)
	reloadTables("tmp", &sTab, &lTab)
	candidate := GP32()
	{
		assert(func(ok LabelRef) {
			// Check if somebody changed src
			tmp := GP64()
			MOVQ(srcBaseQ, tmp)
			CMPQ(tmp, src)
			JEQ(ok)
		})

		cv := GP64()
		nextS := GP32()
		// nextS := s + (s-nextEmit)>>skipLog + 1
		if o.maxSkip == 0 {
			tmp := GP64()
			MOVL(s, tmp.As32())            // tmp = s
			SUBQ(nextEmitL, q(tmp.As32())) // tmp = s - nextEmit
			SHRL(U8(skipLog), tmp.As32())  // tmp = (s - nextEmit) >> skipLog
			LEAL(Mem{Base: s, Disp: 1, Index: tmp, Scale: 1}, nextS)
		} else {
			/*
				nextS = (s-nextEmit)>>7 + 1
				if nextS > maxSkip {
					nextS = s + maxSkip
				} else {
					nextS += s
				}
			*/
			tmp := GP64()
			MOVL(s, tmp.As32())            // tmp = s
			SUBQ(nextEmitL, q(tmp.As32())) // tmp = s - nextEmit
			SHRL(U8(skipLog), tmp.As32())  // tmp = (s - nextEmit) >> skipLog
			CMPL(tmp.As32(), U8(o.maxSkip-1))
			JBE(LabelRef("check_maxskip_ok_" + name))
			LEAL(Mem{Base: s, Disp: o.maxSkip, Scale: 1}, nextS)
			JMP(LabelRef("check_maxskip_cont_" + name))

			Label("check_maxskip_ok_" + name)
			LEAL(Mem{Base: s, Disp: 1, Index: tmp, Scale: 1}, nextS)
			Label("check_maxskip_cont_" + name)
		}
		// if nextS > sLimit {goto emitRemainder}
		{
			CMPQ(q(nextS.As32()), sLimitL)
			JAE(LabelRef("emit_remainder_" + name))
		}
		MOVQ(Mem{Base: src, Index: s, Scale: 1}, cv)
		assert(func(ok LabelRef) {
			// Check if s is valid (we should have jumped above if not)
			tmp := GP64()
			MOVQ(lenSrcQ, tmp)
			CMPQ(tmp, s.As64())
			JA(ok)
		})
		// move nextS to stack.
		MOVQ(q(nextS.As32()), nextSTempL)

		candidateS := GP32()
		lHasher := hashN(o, lHashBytes, lTableBits)
		var slotL, slotS reg.GPVirtual
		{
			sHasher := hashN(o, sHashBytes, sTableBits)
			hash0, hash1 := GP64(), GP64()
			MOVQ(cv, hash0)
			MOVQ(cv, hash1)
			lHasher.hash(hash0)
			sHasher.hash(hash1)
			lTab.LoadIdx(hash0, candidate)
			sTab.LoadIdx(hash1, candidateS)
			// The phrase slots of s, next to the candidates.
			if o.dictB5 && o.keys&keyLong != 0 {
				slotL = loadSlot("pt", hash0)
			}
			if o.dictB5 && o.keys&(keyS0|keyMiss) != 0 {
				slotS = loadSlot("pts", hash1)
			}
			assert(func(ok LabelRef) {
				CMPQ(hash0, U32(lTableSize))
				JB(ok)
			})
			assert(func(ok LabelRef) {
				CMPQ(hash1, U32(sTableSize))
				JB(ok)
			})

			lTab.SaveIdx(s, hash0)
			sTab.SaveIdx(s, hash1)
		}
		// Check if offset exceeds max
		var ccCounter int
		var minPos reg.GPVirtual
		if o.maxOffset > maxOffset && matchOffsetCMOV {
			minPos = GP64()
			LEAL(Mem{Base: s, Disp: -maxOffset + 2}, minPos.As32())
		}
		checkCandidate := func(cand reg.GPVirtual, ifok func()) {
			if o.maxOffset <= maxOffset {
				ifok()
				return
			}
			if matchOffsetCMOV {
				// Use CMOV over JLE to avoid a jump.
				// Intel seems to favor this.
				CMPL(cand.As32(), minPos.As32())
				CMOVLLE(minPos.As32(), cand.As32())
				ifok()
			} else {
				skip := fmt.Sprintf("offset_ok_%d_%s", ccCounter, name)
				ccCounter++
				CMPL(cand.As32(), minPos.As32())
				JL(LabelRef(skip))
				ifok()
				Label(skip)
			}
		}
		longVal := GP64()
		shortVal := GP64()
		// atS is where a match found at s goes: it hands the phrase slots of s to the check of the match.
		atS := LabelRef("candidate_match_" + name)
		if o.dictB5 {
			atS = LabelRef("candidate_match_at_s_" + name)
		}

		// If we have at least 8 bytes match, choose that first.
		checkCandidate(candidate, func() {
			MOVQ(Mem{Base: src, Index: candidate, Scale: 1}, longVal)
			CMPQ(longVal, cv.As64())
			JEQ(atS)
		})

		// Load short early...
		checkCandidate(candidateS, func() {
			MOVQ(Mem{Base: src, Index: candidateS, Scale: 1}, shortVal)
			CMPQ(shortVal, cv.As64())
		})

		// En/disable repeat matching.
		if true {
			// Check repeat at offset checkRep
			const checkRep = 1
			const wantRepeatBytes = 4
			const repeatMask = ((1 << (wantRepeatBytes * 8)) - 1) << (8 * checkRep)
			{
				// rep = s - repeat
				rep := GP32()
				MOVL(s, rep)
				SUBQ(repeatL, q(rep)) // rep = s - repeat

				// if uint32(cv>>(checkRep*8)) == load32(src, s-repeat+checkRep) {
				tmp := GP64()
				mask := GP64()
				MOVQ(Mem{Base: src, Index: rep, Disp: 0, Scale: 1}, tmp.As64())
				MOVQ(U64(repeatMask), mask)
				XORQ(cv.As64(), tmp.As64())
				TESTQ(mask.As64(), tmp.As64())
				// BAIL, no repeat.
				JNE(LabelRef("no_repeat_found_" + name))
			}
			// base = s + checkRep
			base := GP32()
			LEAL(Mem{Base: s, Disp: checkRep}, base)

			// nextEmit before repeat.
			nextEmit := GP32()
			MOVQ(nextEmitL, q(nextEmit))

			// Extend back
			if true {
				i := GP32()
				MOVL(base, i)
				SUBQ(repeatL, q(i))
				JZ(LabelRef("repeat_extend_back_end_" + name))

				Label("repeat_extend_back_loop_" + name)
				// if base <= nextemit {exit}
				CMPL(base.As32(), nextEmit)
				JBE(LabelRef("repeat_extend_back_end_" + name))
				// if src[i-1] == src[base-1]
				tmp, tmp2 := GP64(), GP64()
				MOVB(Mem{Base: src, Index: i, Scale: 1, Disp: -1}, tmp.As8())
				MOVB(Mem{Base: src, Index: base, Scale: 1, Disp: -1}, tmp2.As8())
				CMPB(tmp.As8(), tmp2.As8())
				JNE(LabelRef("repeat_extend_back_end_" + name))
				LEAL(Mem{Base: base, Disp: -1}, base)
				DECL(i)
				JNZ(LabelRef("repeat_extend_back_loop_" + name))
			}
			Label("repeat_extend_back_end_" + name)

			{
				// tmp = s-nextEmit
				tmp := GP64()
				MOVL(base.As32(), tmp.As32())
				SUBQ(nextEmitL, q(tmp.As32()))
				// tmp = &dst + s-nextEmit
				LEAQ(Mem{Base: dst, Index: tmp, Scale: 1, Disp: literalMaxOverhead}, tmp)
				CMPQ(tmp, dstLimitPtrQ)
				JB(LabelRef("repeat_dst_size_check_" + name))
				ri, err := ReturnIndex(0).Resolve()
				if err != nil {
					panic(err)
				}
				MOVQ(U32(0), ri.Addr)
				if o.avx2 {
					VZEROUPPER()
				}
				RET()
			}
			Label("repeat_dst_size_check_" + name)

			// Base is now at start. Emit until base.
			// d += emitLiteral(dst[d:], src[nextEmit:base])
			o.emitLiteralsDstP(nextEmitL, base, src, dst, "repeat_emit_"+name)

			// Extend forward
			{
				// s += 4 + checkRep
				ADDL(U8(wantRepeatBytes+checkRep), s)

				if true {
					// candidate := s - repeat + 4 + checkRep
					MOVL(s, candidate)
					SUBQ(repeatL, q(candidate)) // candidate = s - repeat

					// srcLeft = len(src) - s
					srcLeft := GP64()
					MOVQ(lenSrcQ, srcLeft)
					SUBL(s, srcLeft.As32())
					assert(func(ok LabelRef) {
						// if srcleft < maxint32: ok
						CMPQ(srcLeft, U32(0x7fffffff))
						JB(ok)
					})
					// Forward address
					forwardStart := GP64()
					LEAQ(Mem{Base: src, Index: s, Scale: 1}, forwardStart)
					// End address
					backStart := GP64()
					LEAQ(Mem{Base: src, Index: candidate, Scale: 1}, backStart)

					length := o.matchLen("repeat_extend_"+name, forwardStart, backStart, srcLeft, nil, LabelRef("repeat_extend_forward_end_"+name))
					forwardStart, backStart, srcLeft = nil, nil, nil
					PCALIGN(Imm(16))
					Label("repeat_extend_forward_end_" + name)
					// s+= length
					ADDL(length.As32(), s)
				}
			}
			// Emit
			if true {
				// length = s-base
				length := GP32()
				MOVL(s, length)
				SUBL(base.As32(), length) // length = s - base

				offsetVal := GP32()
				MOVQ(repeatL, q(offsetVal))

				// Emit as repeat...
				o.emitRepeatT5("match_repeat_"+name, length, nil, dst, LabelRef("repeat_end_emit_"+name))

				Label("repeat_end_emit_" + name)
				// Store new dst and nextEmit
				MOVQ(q(s), nextEmitL)
			}
			// Skip the repeat-interior indexing once s is past sLimit: the reads
			// below (src[index1], src[index1+1] with index1=s-2) would otherwise
			// run past the input for a repeat that reaches the block end. Mirrors
			// encodeBlockBetterGo's `if s >= sLimit { goto emitRemainder }` and the
			// match-emit path's sLimit guard before its post-match indexing.
			CMPQ(q(s.As32()), sLimitL)
			JAE(LabelRef("emit_remainder_" + name))
			// Index the interior of the repeat into both tables, like
			// encodeBlockBetterGo. The match-emit path indexes copies; not
			// doing it after repeats left the tables sparse and lost matches.
			// Reload the table base into LOCAL regTables: reloadTables mutates
			// the regTable it's given, and the shared sTab/lTab are reused by the
			// no_repeat / candidate paths emitted below (which are reached without
			// passing through here), so mutating them would leave those paths with
			// a register only loaded on the repeat path -> garbage table base.
			{
				lt, st := lTab, sTab
				reloadTables("tmp", &st, &lt)
				lHasher := hashN(o, lHashBytes, lTableBits)
				sHasher := hashN(o, sHashBytes, sTableBits)
				index0, index1 := GP64(), GP64()
				LEAQ(Mem{Base: base, Disp: 1}, index0) // index0 = base + 1
				LEAQ(Mem{Base: s, Disp: -2}, index1)   // index1 = s - 2

				Label("repeat_index_loop_" + name)
				// for index0 < index1
				CMPQ(index0, index1)
				JAE(LabelRef("search_loop_" + name))

				hash0l, hash0s, hash1l, hash1s := GP64(), GP64(), GP64(), GP64()
				MOVQ(Mem{Base: src, Index: index0, Scale: 1, Disp: 0}, hash0l)
				MOVQ(Mem{Base: src, Index: index0, Scale: 1, Disp: 1}, hash0s)
				MOVQ(Mem{Base: src, Index: index1, Scale: 1, Disp: 0}, hash1l)
				MOVQ(Mem{Base: src, Index: index1, Scale: 1, Disp: 1}, hash1s)
				lHasher.hash(hash0l)
				sHasher.hash(hash0s)
				lHasher.hash(hash1l)
				sHasher.hash(hash1s)

				plusone0, plusone1 := GP64(), GP64()
				LEAQ(Mem{Base: index0, Disp: 1}, plusone0)
				LEAQ(Mem{Base: index1, Disp: 1}, plusone1)
				lt.SaveIdx(index0, hash0l)
				st.SaveIdx(plusone0, hash0s)
				lt.SaveIdx(index1, hash1l)
				st.SaveIdx(plusone1, hash1s)

				ADDQ(U8(2), index0)
				SUBQ(U8(2), index1)
				JMP(LabelRef("repeat_index_loop_" + name))
			}
		}
		PCALIGN(Imm(16))
		Label("no_repeat_found_" + name)
		{
			// Check candidates are ok. All must be < s and < len(src)
			assert(func(ok LabelRef) {
				tmp := GP64()
				MOVQ(lenSrcQ, tmp)
				CMPL(tmp.As32(), candidate)
				JA(ok)
			})
			assert(func(ok LabelRef) {
				CMPL(s, candidate)
				JA(ok)
			})
			assert(func(ok LabelRef) {
				tmp := GP64()
				MOVQ(lenSrcQ, tmp)
				CMPL(tmp.As32(), candidateS)
				JA(ok)
			})
			assert(func(ok LabelRef) {
				CMPL(s, candidateS)
				JA(ok)
			})

			checkCandidate(candidate, func() {
				CMPL(longVal.As32(), cv.As32())
				JEQ(atS)
			})
			if o.dictB {
				// The long content table goes before the short table of the block.
				dictBProbe("dt", cv, dictBLong, candidate)
				CMPL(Mem{Base: src, Index: candidate, Scale: 1}, cv.As32())
				JEQ(atS)
			}

			// if uint32(cv) == load32(src, candidateS)
			checkCandidate(candidateS, func() {
				CMPL(shortVal.As32(), cv.As32())
				JEQ(LabelRef("candidateS_match_" + name))
			})
			if o.dictB {
				dictBProbe("dts", cv, dictBShort, candidate)
				CMPL(Mem{Base: src, Index: candidate, Scale: 1}, cv.As32())
				JEQ(atS)
			}
			if o.dictB5 && o.keys&keyMiss != 0 {
				// The entry of the slots of s that gains the most, the long one on a tie, if it gains.
				none, best := LabelRef("dict_search_none_"+name), LabelRef("dict_search_best_"+name)
				ll := GP64()
				MOVL(s, ll.As32())
				SUBQ(nextEmitL, ll)
				MOVQ(U32(0), b5.n)
				if slotL != nil {
					short := LabelRef("dict_search_short_" + name)
					b5.check(src, q(s), ll, slotL, lenSrcQ, false, short)
					Label(string(short))
				}
				b5.check(src, q(s), ll, slotS, lenSrcQ, true, best)
				Label(string(best))
				CMPQ(b5.n, U8(0))
				JEQ(none)
				b5.gains(none)
				JMP(LabelRef("dict_entry_" + name))
				Label(string(none))
			}

			// No match found, next loop
			// s = nextS
			MOVQ(nextSTempL, q(s))
			JMP(LabelRef("search_loop_" + name))

			// Short match at s, try a long candidate at s+1
			Label("candidateS_match_" + name)
			var slot1 reg.GPVirtual
			if true {
				hash0 := GP64()
				SHRQ(U8(8), cv)
				MOVQ(cv, hash0)
				lHasher.hash(hash0)
				lTab.LoadIdx(hash0, candidate)
				if o.dictB5 && o.keys&keyLong != 0 {
					slot1 = loadSlot("pt", hash0)
				}
				INCL(s)
				assert(func(ok LabelRef) {
					CMPQ(hash0, U32(lTableSize))
					JB(ok)
				})
				lTab.SaveIdx(s, hash0)
				checkCandidate(candidate, func() {
					CMPL(Mem{Base: src, Index: candidate, Scale: 1}, cv.As32())
					if o.dictB5 {
						JEQ(LabelRef("candidate_match_at_s1_" + name))
					} else {
						JEQ(LabelRef("candidate_match_" + name))
					}
				})
				// No match, decrement s again and use short match at s...
				DECL(s)
			}
			MOVL(candidateS, candidate)
			if o.dictB5 {
				// A match found at s takes the slots of s, a long match at s+1 the long slot of s+1.
				Label(string(atS))
				for _, v := range []struct {
					slot    reg.GPVirtual
					dst, at Mem
				}{{slotL, b5.slot, b5.at}, {slotS, b5.slotS, b5.atS}} {
					if v.slot != nil {
						MOVQ(v.slot, v.dst)
						MOVQ(q(s), v.at)
					} else {
						MOVQ(I32(-1), v.at)
					}
				}
				JMP(LabelRef("candidate_match_" + name))
				Label("candidate_match_at_s1_" + name)
				if slot1 != nil {
					MOVQ(slot1, b5.slot)
					MOVQ(q(s), b5.at)
				} else {
					MOVQ(I32(-1), b5.at)
				}
				MOVQ(I32(-1), b5.atS)
			}
		}
	}

	PCALIGN(Imm(16))
	Label("candidate_match_" + name)
	// We have a match at 's' with src offset in "candidate" that matches at least 4 bytes.
	// Extend backwards
	if true {
		ne := GP32()
		MOVQ(nextEmitL, q(ne))
		// Make sure we don't extend back out of buffer.
		TESTL(candidate, candidate)
		JZ(LabelRef("match_extend_back_end_" + name))

		// candidate is tested when decremented, so we loop back here.
		Label("match_extend_back_loop_" + name)
		// if s <= nextEmit {exit}
		CMPL(s, ne)
		JBE(LabelRef("match_extend_back_end_" + name))
		// if src[candidate-1] == src[s-1]
		tmp, tmp2 := GP64(), GP64()
		MOVB(Mem{Base: src, Index: candidate, Scale: 1, Disp: -1}, tmp.As8())
		MOVB(Mem{Base: src, Index: s, Scale: 1, Disp: -1}, tmp2.As8())
		CMPB(tmp.As8(), tmp2.As8())
		JNE(LabelRef("match_extend_back_end_" + name))
		LEAL(Mem{Base: s, Disp: -1}, s)
		DECL(candidate)
		JZ(LabelRef("match_extend_back_end_" + name))
		JMP(LabelRef("match_extend_back_loop_" + name))
	}
	Label("match_extend_back_end_" + name)

	// Bail if we exceed the maximum size.
	if true {
		// tmp = s-nextEmit
		tmp := GP64()
		MOVL(s, tmp.As32())
		SUBQ(nextEmitL, q(tmp.As32()))
		// tmp = &dst + s-nextEmit
		LEAQ(Mem{Base: dst, Index: tmp, Scale: 1, Disp: literalMaxOverhead}, tmp)
		CMPQ(tmp, dstLimitPtrQ)
		JB(LabelRef("match_dst_size_check_" + name))
		ri, err := ReturnIndex(0).Resolve()
		if err != nil {
			panic(err)
		}
		MOVQ(U32(0), ri.Addr)
		if o.avx2 {
			VZEROUPPER()
		}
		RET()
	}
	Label("match_dst_size_check_" + name)

	base := GP32()
	MOVL(s, base.As32())

	// s+=4, candidate+=4
	ADDL(U8(4), s)
	ADDL(U8(4), candidate)
	// Extend the 4-byte match as long as possible and emit copy.
	{
		assert(func(ok LabelRef) {
			// s must be > candidate cannot be equal.
			CMPL(s, candidate)
			JA(ok)
		})
		// srcLeft = len(src) - s
		srcLeft := GP64()
		MOVQ(lenSrcQ, srcLeft)
		SUBL(s, srcLeft.As32())
		assert(func(ok LabelRef) {
			// if srcleft < maxint32: ok
			CMPQ(srcLeft, U32(0x7fffffff))
			JB(ok)
		})

		a, b := GP64(), GP64()
		LEAQ(Mem{Base: src, Index: s, Scale: 1}, a)
		LEAQ(Mem{Base: src, Index: candidate, Scale: 1}, b)
		length := o.matchLen("match_nolit_"+name,
			a, b,
			srcLeft,
			nil,
			LabelRef("match_nolit_end_"+name),
		)
		PCALIGN(Imm(16))
		Label("match_nolit_end_" + name)
		assert(func(ok LabelRef) {
			CMPL(length.As32(), U32(math.MaxInt32))
			JB(ok)
		})
		a, b, srcLeft = nil, nil, nil

		offset := GP64()
		offset32 := offset.As32()
		{
			// offset = base - candidate
			MOVL(s, offset32)
			SUBL(candidate, offset32)

			// NOT REPEAT
			{
				// Bail if the match is equal or worse to the encoding.
				if o.maxOffset > maxCopy2Offset {
					// Only bail a minimal 4-byte match at a far (copy3) offset
					// that isn't the current repeat — mirrors encodeBlockBetterGo.
					// Bailing 5-byte matches and repeats (as before) cost ratio.
					CMPL(length.As32(), U8(0))
					JA(LabelRef("match_length_ok_" + name))
					CMPL(offset32, U32(maxCopy2Offset))
					JBE(LabelRef("match_length_ok_" + name))
					CMPQ(q(offset32), repeatL)
					JE(LabelRef("match_length_ok_" + name))
					// Match is equal or worse to the encoding.
					MOVQ(nextSTempL, q(s))
					INCL(s)
					JMP(LabelRef("search_loop_" + name))
					Label("match_length_ok_" + name)
				}
				if o.dictB5 {
					// The entry of the slots of the match, if it starts where the search found it, that gains the most,
					// the long one on a tie, replaces the match where it gains more.
					copy, short, best := LabelRef("dict_match_copy_"+name), LabelRef("dict_match_short_"+name), LabelRef("dict_match_best_"+name)
					ll := GP64()
					MOVL(base, ll.As32())
					SUBQ(nextEmitL, ll)
					MOVQ(U32(0), b5.n)
					CMPQ(b5.at, q(base))
					JNE(short)
					b5.check(src, q(base), ll, b5.slot, lenSrcQ, false, short)
					Label(string(short))
					CMPQ(b5.atS, q(base))
					JNE(best)
					b5.check(src, q(base), ll, b5.slotS, lenSrcQ, true, best)
					Label(string(best))
					CMPQ(b5.n, U8(0))
					JEQ(copy)
					total := GP64()
					LEAQ(Mem{Base: q(length), Disp: 4}, total)
					b5.better(offset, total, copy)
					MOVL(base, s)
					JMP(LabelRef("dict_entry_" + name))
					Label(string(copy))
				}
				// Store updated repeat
				MOVQ(q(offset32), repeatL)
				Comment("Check if we can combine lit+copy")
				litLen := GP64()
				nextEmit := GP64()
				MOVQ(nextEmitL, q(nextEmit.As64()))

				MOVL(base, litLen.As32())
				SUBL(nextEmit.As32(), litLen.As32())
				JZ(LabelRef("match_emit_nolits_" + name)) // If == 0
				CMPL(offset32, U32(minCopy2Offset))
				JL(LabelRef("match_emit_lits_" + name)) // If offset < 64
				// Check if copy 2 or copy 3
				lits := GP32()
				if o.maxOffset > maxCopy2Offset {
					CMPL(offset32, U32(maxCopy2Offset))
					JA(LabelRef("match_emit_copy3_" + name))
				}
				CMPL(litLen.As32(), U8(4))
				JA(LabelRef("match_emit_lits_" + name)) // If > 4
				// Emit as copy2+lits
				// Read literals to store after copy.
				// We are safe to emit combined copy and literals.
				// Read literals to store after copy.
				MOVL(Mem{Base: src, Index: nextEmit, Scale: 1}, lits)
				ADDL(length.As32(), s)     // s += length (length is destroyed, use it now)
				ADDL(U8(4), length.As32()) // length += 4
				MOVQ(q(s), nextEmitL)      // nextEmit = s
				remain := o.emitCopy2WithLits("match_emit_lits_copy2_"+name, length, offset, litLen, nil, dst)
				// After copy2+lits, emit lits and repeat if needed.
				Label("match_emit_copy2_lits" + name)
				MOVL(lits.As32(), Mem{Base: dst})
				ADDQ(litLen.As64(), dst) // dst += litLen
				TESTL(remain.As32(), remain.As32())
				JZ(LabelRef("match_nolit_emitcopy_end_" + name))
				o.emitRepeatT5("match_emit_repeat_copy2_"+name, remain, nil, dst, LabelRef("match_nolit_emitcopy_end_"+name))

				if o.maxOffset > maxCopy2Offset {
					Label("match_emit_copy3_" + name)
					CMPL(litLen.As32(), U8(3))
					JA(LabelRef("match_emit_lits_" + name)) // If > 3

					// nextEmit = GP64()
					MOVQ(nextEmitL, q(nextEmit.As64()))

					// We are safe to emit combined copy and literals.
					// Read literals to store after copy.
					MOVL(Mem{Base: src, Index: nextEmit, Scale: 1}, lits)

					ADDL(length.As32(), s)     // s += length (length is destroyed, use it now)
					ADDL(U8(4), length.As32()) // length += 4
					MOVQ(q(s), nextEmitL)      // nextEmit = s
					o.emitCopy3("match_emit_lits_"+name, length, offset, nil, dst, litLen, LabelRef("match_emit_copy_lits"+name))
					Label("match_emit_copy_lits" + name)
					MOVL(lits.As32(), Mem{Base: dst})
					ADDQ(litLen.As64(), dst) // dst += litLen
					JMP(LabelRef("match_nolit_emitcopy_end_" + name))
				}

				// Emit separate lits + copy....
				Label("match_emit_lits_" + name)
				{
					LEAQ(Mem{Base: src, Index: nextEmit, Scale: 1}, nextEmit)
					o.emitLiteral("match_emit_"+name, litLen, nil, dst, nextEmit, LabelRef("match_emit_nolits_"+name), true)
				}

				Label("match_emit_nolits_" + name)
				ADDL(length.As32(), s)     // s += length (length is destroyed, use it now)
				ADDL(U8(4), length.As32()) // length += 4
				MOVQ(q(s), nextEmitL)      // nextEmit = s
				o.emitCopy("match_nolit_"+name, length, offset, nil, dst, LabelRef("match_nolit_emitcopy_end_"+name))

				// Jumps at end
			}
		}
		Label("match_nolit_emitcopy_end_" + name)

		// if s >= sLimit { end }
		{
			CMPQ(q(s.As32()), sLimitL)
			JAE(LabelRef("emit_remainder_" + name))
		}

		// Bail if we exceed the maximum size.
		{
			CMPQ(dst, dstLimitPtrQ)
			JB(LabelRef("match_nolit_dst_ok_" + name))
			ri, err := ReturnIndex(0).Resolve()
			if err != nil {
				panic(err)
			}
			MOVQ(U32(0), ri.Addr)
			if o.avx2 {
				VZEROUPPER()
			}
			RET()
		}
	}
	Label("match_nolit_dst_ok_" + name)
	reloadTables("tmp", &sTab, &lTab)
	if true {
		lHasher := hashN(o, lHashBytes, lTableBits)
		sHasher := hashN(o, sHashBytes, sTableBits)

		index0, index1 := GP64(), GP64()
		// index0 := base + 1
		LEAQ(Mem{Base: base, Disp: 1}, index0)
		// index1 := s - 2
		LEAQ(Mem{Base: s, Disp: -2}, index1)
		hash0l, hash0s, hash1l, hash1s := GP64(), GP64(), GP64(), GP64()
		MOVQ(Mem{Base: src, Index: index0, Scale: 1, Disp: 0}, hash0l)
		MOVQ(Mem{Base: src, Index: index0, Scale: 1, Disp: 1}, hash0s)
		MOVQ(Mem{Base: src, Index: index1, Scale: 1, Disp: 0}, hash1l)
		MOVQ(Mem{Base: src, Index: index1, Scale: 1, Disp: 1}, hash1s)

		lHasher.hash(hash0l)
		sHasher.hash(hash0s)
		lHasher.hash(hash1l)
		sHasher.hash(hash1s)

		plusone0, plusone1 := GP64(), GP64()
		LEAQ(Mem{Base: index0, Disp: 1}, plusone0)
		LEAQ(Mem{Base: index1, Disp: 1}, plusone1)
		lTab.SaveIdx(index0, hash0l)
		lTab.SaveIdx(index1, hash1l)

		// index2 := (index0 + index1 + 1) >> 1
		index2 := GP64()
		LEAQ(Mem{Base: index1, Disp: 1, Index: index0, Scale: 1}, index2)
		SHRQ(U8(1), index2)

		ADDQ(U8(1), index0)
		SUBQ(U8(1), index1)
		sTab.SaveIdx(plusone0, hash0s)
		sTab.SaveIdx(plusone1, hash1s)

		Label("index_loop_" + name)
		// for index2 < index1
		CMPQ(index2, index1)
		JAE(LabelRef("search_loop_" + name))
		hash0l, hash1l = GP64(), GP64()
		MOVQ(Mem{Base: src, Index: index0, Scale: 1, Disp: 0}, hash0l)
		MOVQ(Mem{Base: src, Index: index2, Scale: 1, Disp: 0}, hash1l)
		lHasher.hash(hash0l)
		lHasher.hash(hash1l)
		lTab.SaveIdx(index0, hash0l)
		// hash1l hashes src[index2], so index it at index2, not the loop-invariant
		// index1 (mirrors encodeBlockBetterGo). Indexing it at index1 filed half the
		// match interior under a stale position, so those lookups never matched.
		lTab.SaveIdx(index2, hash1l)

		ADDQ(U8(2), index0)
		ADDQ(U8(2), index2)
		JMP(LabelRef("index_loop_" + name))
	}

	if o.dictB5 {
		// An entry at s, with the literals before it. It is indexed as a match.
		Label("dict_entry_" + name)
		ll, tmp := GP64(), GP64()
		MOVL(s, ll.As32())
		SUBQ(nextEmitL, ll)
		LEAQ(Mem{Base: dst, Index: ll, Scale: 1, Disp: literalMaxOverhead}, tmp)
		CMPQ(tmp, dstLimitPtrQ)
		JB(LabelRef("dict_entry_ok_" + name))
		ri, err := ReturnIndex(0).Resolve()
		if err != nil {
			panic(err)
		}
		MOVQ(U32(0), ri.Addr)
		RET()
		Label("dict_entry_ok_" + name)
		MOVL(s, base)
		b5.emitEntry(o, src, dst, s, nextEmitL)
		MOVQ(q(s), nextEmitL)
		JMP(LabelRef("match_nolit_emitcopy_end_" + name))
	}

	Label("emit_remainder_" + name)
	// Bail if we exceed the maximum size.
	// if d+len(src)-nextEmitL > dstLimitPtrQ {	return 0
	{
		// remain = len(src) - nextEmit
		remain := GP64()
		MOVQ(lenSrcQ, remain)
		SUBQ(nextEmitL, q(remain.As32()))

		dstExpect := GP64()
		// dst := dst + (len(src)-nextEmitL)

		LEAQ(Mem{Base: dst, Index: remain, Scale: 1, Disp: literalMaxOverhead}, dstExpect)
		CMPQ(dstExpect, dstLimitPtrQ)
		JB(LabelRef("emit_remainder_ok_" + name))
		ri, err := ReturnIndex(0).Resolve()
		if err != nil {
			panic(err)
		}
		MOVQ(U32(0), ri.Addr)
		if o.avx2 {
			VZEROUPPER()
		}
		RET()
		Label("emit_remainder_ok_" + name)
	}
	// emitLiteral(dst[d:], src[nextEmitL:])
	emitEnd := GP64()
	MOVQ(lenSrcQ, emitEnd)

	// Emit final literals.
	// Since we may be at the end of source,
	// we cannot have output margin.
	x := o.outputMargin
	o.outputMargin = 0
	o.emitLiteralsDstP(nextEmitL, emitEnd, src, dst, "emit_remainder_"+name)
	o.outputMargin = x

	// Assert size is < limit
	assert(func(ok LabelRef) {
		// if dstBaseQ <  dstLimitPtrQ: ok
		CMPQ(dst, dstLimitPtrQ)
		JB(ok)
	})

	// length := start - base (ptr arithmetic)
	length := GP64()
	dstBase := Load(Param("dst").Base(), GP64())
	MOVQ(dst, length)
	SUBQ(dstBase, length)

	// Assert size is < len(src)
	assert(func(ok LabelRef) {
		// if len(src) >= length: ok
		CMPQ(lenSrcQ, length)
		JAE(ok)
	})
	// Assert size is < len(dst)
	assert(func(ok LabelRef) {
		// if len(dst) >= length: ok
		CMPQ(lenDstQ, length)
		JAE(ok)
	})
	if o.dictB5 {
		ents := GP64()
		MOVQ(b5.ents, ents)
		SHLQ(U8(32), ents)
		ORQ(ents, length)
	}
	Store(length, ReturnIndex(0))
	if o.avx2 {
		VZEROUPPER()
	}
	RET()
}

// emitLiterals emits literals from nextEmit to base, updates nextEmit, dstBase.
// Checks if base == nextemit.
// src & base are untouched.
func (o options) emitLiteralsDstP(nextEmitL Mem, base reg.GPVirtual, src, dst reg.GPVirtual, name string) {
	Comment("emitLiteralsDstP")
	nextEmit, litLen, litBase := GP32(), GP32(), GP64()
	MOVQ(nextEmitL, q(nextEmit))
	CMPL(nextEmit, base.As32())
	JEQ(LabelRef("emit_literal_done_" + name))
	MOVL(base.As32(), litLen.As32())

	// Base is now next emit.
	MOVQ(q(base.As32()), nextEmitL)

	// litBase = src[nextEmitL:]
	LEAQ(Mem{Base: src, Index: nextEmit, Scale: 1}, litBase)
	SUBL(nextEmit, litLen.As32()) // litlen = base - nextEmit

	// Load (and store when we return)
	o.emitLiteral(name, litLen, nil, dst, litBase, LabelRef("emit_literal_done_"+name), true)
	Label("emit_literal_done_" + name)
}

type hashGen struct {
	bytes     int
	tablebits int
	mulreg    reg.GPVirtual
	clear     reg.GPVirtual
	o         options
}

// hashN uses multiply to get a 'output' hash on the hash of the lowest 'bytes' bytes in value.
func hashN(o options, hashBytes, tablebits int) hashGen {
	h := hashGen{
		bytes:     hashBytes,
		tablebits: tablebits,
		mulreg:    GP64(),
		o:         o,
	}
	if o.bmi2 {
		if hashBytes < 8 {
			h.clear = GP64()
			MOVQ(U8(hashBytes*8), h.clear)
		}
		MOVQ(U8(tablebits), h.mulreg)
		return h
	}
	MOVQ(Imm(hashPrime(hashBytes)), h.mulreg)
	return h
}

// hashPrime returns the multiplier of the hashes of hashBytes bytes.
func hashPrime(hashBytes int) uint64 {
	switch hashBytes {
	case 3:
		return 506832829
	case 4:
		return 2654435761
	case 5:
		return 889523592379
	case 6:
		return 227718039650203
	case 7:
		return 58295818150454627
	case 8:
		return 0xcf1bbcdcb7a56463
	}
	panic("invalid hash length")
}

// hash uses multiply to get hash of the value.
func (h hashGen) hash(val reg.GPVirtual) {
	if h.o.bmi2 {
		if h.bytes < 8 {
			BZHIQ(val, h.clear, val)
		}
		CRC32Q(val, val)
		BZHIQ(val, h.mulreg, val)
	}
	// Move value to top of register.
	if h.bytes < 8 {
		SHLQ(U8(64-8*h.bytes), val)
	}
	//  329 AMD64               :IMUL r64, r64                         L:   0.86ns=  3.0c  T:   0.29ns=  1.00c
	// 2020 BMI2                :MULX r64, r64, r64                    L:   1.14ns=  4.0c  T:   0.29ns=  1.00c
	IMULQ(h.mulreg, val)
	// Move value to bottom
	// 2032 BMI2                :SHRX r64, r64, r64                    L:   0.29ns=  1.0c  T:   0.12ns=  0.42c
	//  236 AMD64               :SHR r64, imm8                         L:   0.29ns=  1.0c  T:   0.13ns=  0.46c
	SHRQ(U8(64-h.tablebits), val)
}

func (o options) genEmitLiteral() {
	TEXT("emitLiteral", NOSPLIT, "func(dst, lit []byte) int")
	Doc("emitLiteral writes a literal chunk and returns the number of bytes written.", "",
		"It assumes that:",
		fmt.Sprintf("  dst is long enough to hold the encoded bytes with margin of %d bytes", o.outputMargin),
		"  0 <= len(lit) && len(lit) <= math.MaxUint32", "")
	Pragma("noescape")

	dstBase, litBase, litLen, retval := GP64(), GP64(), GP64(), GP64()
	Load(Param("lit").Len(), litLen)
	Load(Param("dst").Base(), dstBase)
	Load(Param("lit").Base(), litBase)
	TESTQ(litLen, litLen)
	JZ(LabelRef("emit_literal_end_standalone_skip"))
	o.emitLiteral("standalone", litLen, retval, dstBase, litBase, "emit_literal_end_standalone", false)

	Label("emit_literal_end_standalone_skip")
	XORQ(retval, retval)

	Label("emit_literal_end_standalone")
	Store(retval, ReturnIndex(0))
	RET()
}

// emitLiteral can be used for inlining an emitLiteral call.
// litLen must be > 0.
// stack must have at least 32 bytes.
// retval will contain emitted bytes, but can be nil if this is not interesting.
// dstBase and litBase are updated.
// Uses 2 GP registers.
// If updateDst is true dstBase will have the updated end pointer and an additional register will be used.
func (o options) emitLiteral(name string, litLen, retval, dstBase, litBase reg.GPVirtual, end LabelRef, updateDst bool) {
	Comment("emitLiteral")
	n := GP32()
	n16 := GP32()

	// litLen must be > 0
	assert(func(ok LabelRef) {
		TESTL(litLen.As32(), litLen.As32())
		JNZ(ok)
	})

	assert(func(ok LabelRef) {
		CMPL(litLen.As32(), U32(8<<20))
		JBE(ok)
	})

	// We always add litLen bytes
	if retval != nil {
		MOVL(litLen.As32(), retval.As32())
	}
	// n = litlen - 1
	LEAL(Mem{Base: litLen.As32(), Disp: -1}, n)

	// Find number of bytes to emit for tag.
	CMPL(n.As32(), U8(29))
	JB(LabelRef("one_byte_" + name))
	SUBL(U8(29), n.As32())
	CMPL(n.As32(), U32(1<<8))
	JB(LabelRef("two_bytes_" + name))
	// The 3-byte form covers literals up to 30+65535 bytes, so only size
	// classes that allow longer literals need the 4-byte form.
	if o.maxLen >= 30+1<<16 {
		CMPL(n.As32(), U32(1<<16))
		JB(LabelRef("three_bytes_" + name))

		Label("four_bytes_" + name)
		if !o.skipOutput {
			MOVL(n, n16)
			SHRL(U8(16), n16.As32())
			MOVB(U8(31<<3), Mem{Base: dstBase})
			MOVW(n.As16(), Mem{Base: dstBase, Disp: 1})
			MOVB(n16.As8(), Mem{Base: dstBase, Disp: 3})
		}
		if retval != nil {
			ADDQ(U8(4), retval)
		}
		ADDQ(U8(4), dstBase)
		ADDL(U8(29), n.As32())
		JMP(LabelRef("memmove_long_" + name))
	}
	Label("three_bytes_" + name)
	if !o.skipOutput {
		MOVB(U8(30<<3), Mem{Base: dstBase})
		MOVW(n.As16(), Mem{Base: dstBase, Disp: 1})
	}
	if retval != nil {
		ADDQ(U8(3), retval)
	}
	ADDQ(U8(3), dstBase)
	ADDL(U8(29), n.As32())
	JMP(LabelRef("memmove_long_" + name))

	Label("two_bytes_" + name)
	if !o.skipOutput {
		MOVB(U8(29<<3), Mem{Base: dstBase})
		MOVB(n.As8(), Mem{Base: dstBase, Disp: 1})
	}
	ADDL(U8(29), n.As32())
	if retval != nil {
		ADDQ(U8(2), retval)
	}
	ADDQ(U8(2), dstBase)
	CMPL(n.As32(), U8(64))
	JB(LabelRef("memmove_mid" + name))
	JMP(LabelRef("memmove_long_" + name))

	Label("one_byte_" + name)
	if !o.skipOutput {
		SHLB(U8(3), n.As8())
		MOVB(n.As8(), Mem{Base: dstBase})
	}
	if retval != nil {
		ADDQ(U8(1), retval)
	}
	ADDQ(U8(1), dstBase)
	// Fallthrough

	Label("memmove_" + name)

	// copy(dst[i:], lit)
	dstEnd := GP64()
	copyEnd := end
	if updateDst {
		copyEnd = LabelRef("memmove_end_copy_" + name)
		LEAQ(Mem{Base: dstBase, Index: litLen, Scale: 1}, dstEnd)
	}
	if !o.skipOutput {
		length := GP64()
		MOVL(litLen.As32(), length.As32())

		// We wrote one byte, we have that less in output margin.
		o.outputMargin--
		// updates litBase.
		o.genMemMoveShort("emit_lit_memmove_"+name, dstBase, litBase, length, copyEnd, 1)
		o.outputMargin++
	}
	if updateDst {
		Label("memmove_end_copy_" + name)
		MOVQ(dstEnd, dstBase)
	}
	JMP(end)

	dstEnd = GP64()
	copyEnd = end

	// 30 -> 64 bytes
	Label("memmove_mid" + name)
	// copy(dst[i:], lit)
	if updateDst {
		copyEnd = LabelRef("memmove_mid_end_copy_" + name)
		LEAQ(Mem{Base: dstBase, Index: litLen, Scale: 1}, dstEnd)
	}
	if !o.skipOutput {
		length := GP64()
		MOVL(litLen.As32(), length.As32())

		// We wrote 2 bytes, we have that less in output margin.
		o.outputMargin -= 2
		// updates litBase.
		o.genMemMoveShort("emit_lit_memmove_mid_"+name, dstBase, litBase, length, copyEnd, 30)
		o.outputMargin += 2
	}
	if updateDst {
		Label("memmove_mid_end_copy_" + name)
		MOVQ(dstEnd, dstBase)
	}
	JMP(end)

	// > 64 bytes
	Label("memmove_long_" + name)

	// copy(dst[i:], lit)
	dstEnd = GP64()
	copyEnd = end
	if updateDst {
		copyEnd = LabelRef("memmove_end_copy_long_" + name)
		LEAQ(Mem{Base: dstBase, Index: litLen, Scale: 1}, dstEnd)
	}
	if !o.skipOutput {
		length := GP64()
		MOVL(litLen.As32(), length.As32())

		// updates litBase.
		o.genMemMoveLong("emit_lit_memmove_long_"+name, dstBase, litBase, length, copyEnd)
	}
	if updateDst {
		Label("memmove_end_copy_long_" + name)
		MOVQ(dstEnd, dstBase)
	}
	JMP(end)
	// Should be unreachable
	if debug {
		INT(Imm(3))
	}
	return
}

// genEmitRepeat generates a standlone emitRepeat.
func (o options) genEmitRepeat() {
	TEXT("emitRepeat", NOSPLIT, "func(dst []byte, length int) int")
	Doc("emitRepeat writes a repeat chunk and returns the number of bytes written.",
		"Length must be at least 4 and < 1<<32.",
		"dst must have room for the encoded bytes and one more: 3-byte lengths are stored with 4 bytes.", "")
	Pragma("noescape")

	dstBase, length, retval := GP64(), GP64(), GP64()

	// retval = 0
	XORQ(retval, retval)

	Load(Param("dst").Base(), dstBase)
	Load(Param("length"), length)
	o.emitRepeat("standalone", length, retval, dstBase, LabelRef("gen_emit_repeat_end"))
	Label("gen_emit_repeat_end")
	Store(retval, ReturnIndex(0))
	RET()
}

// emitRepeat can be used for inlining an emitRepeat call.
// length >= 4 and < 1<<32
// length is not modified. dstBase is updated. retval is added to input.
// retval can be nil.
// Will jump to end label when finished.
// Uses 1 GP register.
func (o options) emitRepeat(name string, length reg.GPVirtual, retval reg.GPVirtual, dstBase reg.GPVirtual, end LabelRef) {
	Comment("emitRepeat")
	Label("emit_repeat_again_" + name)

	// if length <= 28 - one byte
	CMPL(length.As32(), U8(29))
	JBE(LabelRef("repeat_one_" + name))
	o.emitRepeatLong(name, length, retval, dstBase, end)

	Label("repeat_one_" + name)
	if !o.skipOutput {
		storeLen := GP64()
		XORL(storeLen.As32(), storeLen.As32())
		LEAL(Mem{Base: storeLen, Index: length.As32(), Scale: 8, Disp: tagRepeat - (1 * 8)}, storeLen.As32())
		MOVB(storeLen.As8(), Mem{Base: dstBase}) // dst[0] = (length-1)<<3 | tagRepeat
	}
	if retval != nil {
		ADDQ(U8(1), retval) // i += 1
	}
	ADDQ(U8(1), dstBase) // dst += 1
	JMP(end)
}

// emitRepeatLong is emitRepeat for length >= 30.
func (o options) emitRepeatLong(name string, length reg.GPVirtual, retval reg.GPVirtual, dstBase reg.GPVirtual, end LabelRef) {
	storeLen := GP64()
	// length < 256 (-1-29)
	LEAL(Mem{Base: length.As32(), Disp: -30}, storeLen.As32())
	CMPL(length.As32(), U32(1+29+256))
	JB(LabelRef("repeat_two_" + name))

	// length < 65536 (-1-29)
	CMPL(length.As32(), U32(1+29+65536))
	JB(LabelRef("repeat_three_" + name))

	// Label("repeat_four_" + name)
	if !o.skipOutput {
		MOVB(U8(31<<3|tagRepeat), Mem{Base: dstBase})      // dst[0] = 31<<3 | tagRepeat
		MOVL(storeLen.As32(), Mem{Base: dstBase, Disp: 1}) // dst[1..3] = uint32(storeLen)
	}
	if retval != nil {
		ADDQ(U8(4), retval) // i += 4
	}
	ADDQ(U8(4), dstBase) // dst += 4
	JMP(end)

	Label("repeat_three_" + name)
	if !o.skipOutput {
		MOVB(U8(30<<3|tagRepeat), Mem{Base: dstBase})      // dst[0] = 30<<3 | tagRepeat
		MOVW(storeLen.As16(), Mem{Base: dstBase, Disp: 1}) // dst[1..2] = uint16(storeLen)
	}
	if retval != nil {
		ADDQ(U8(3), retval) // i += 3
	}
	ADDQ(U8(3), dstBase) // dst += 3
	JMP(end)

	Label("repeat_two_" + name)
	if !o.skipOutput {
		MOVB(U8(29<<3|tagRepeat), Mem{Base: dstBase})     // dst[0] = 29<<3 | tagRepeat
		MOVB(storeLen.As8(), Mem{Base: dstBase, Disp: 1}) // dst[1] = uint16(storeLen)
	}
	if retval != nil {
		ADDQ(U8(2), retval) // i += 2
	}
	ADDQ(U8(2), dstBase) // dst += 2
	JMP(end)
}

// emitCopy writes a copy chunk and returns the number of bytes written.
//
// It assumes that:
//	dst has room for the encoded bytes and one more: 3-byte lengths are stored with 4 bytes
//	1 <= offset && offset <= math.MaxUint32
//	4 <= length && length <= 1 << 24

// genEmitCopy generates a standlone emitCopy
func (o options) genEmitCopy() {
	TEXT("emitCopy", NOSPLIT, "func(dst []byte, offset, length int) int")
	Doc("emitCopy writes a copy chunk and returns the number of bytes written.", "",
		"It assumes that:",
		"  dst has room for the encoded bytes and one more: 3-byte lengths are stored with 4 bytes",
		"  1 <= offset && offset <= math.MaxUint32",
		"  4 <= length && length <= 1 << 24", "")
	Pragma("noescape")

	dstBase, offset, length, retval := GP64(), GP64(), GP64(), GP64()

	//	i := 0
	XORQ(retval, retval)
	Load(Param("dst").Base(), dstBase)
	Load(Param("offset"), offset)
	Load(Param("length"), length)
	o.emitCopy("standalone", length, offset, retval, dstBase, LabelRef("gen_emit_copy_end"))
	Label("gen_emit_copy_end")
	Store(retval, ReturnIndex(0))
	RET()
}

func (o options) genEmitCopyLits2() {
	TEXT("emitCopyLits2", NOSPLIT, "func(dst, lits []byte, offset, length int) int")
	Doc("emitCopyLits2 writes a copy chunk and returns the number of bytes written.", "",
		"It assumes that:",
		"  dst has room for the encoded bytes and one more: 3-byte lengths are stored with 4 bytes",
		"  1 <= len(lits) && len(lits) <= 4",
		"  64 <= offset && offset <= 65599",
		"  4 <= length && length <= MaxBlockSize", "")
	Pragma("noescape")

	dstBase, offset, length, retval, nlits := GP64(), GP64(), GP64(), GP64(), GP64()

	//	i := 0
	XORQ(retval, retval)
	Load(Param("dst").Base(), dstBase)
	Load(Param("lits").Len(), nlits)
	Load(Param("offset"), offset)
	Load(Param("length"), length)
	CMPL(length.As32(), U8(11))
	remain := o.emitCopy2WithLits("standalone_lits2", length, offset, nlits, retval, dstBase)
	Label("gen_emit_copy_lits_copylits2")
	litBase := GP64()
	Load(Param("lits").Base(), litBase)
	o.genMemMoveVeryShort("standalone_emitcopy2_lits", dstBase, litBase, nlits, LabelRef("standalone_emitcopy2_lits_end"), 4)
	Label("standalone_emitcopy2_lits_end")

	ADDQ(nlits, retval)
	ADDQ(nlits, dstBase)

	TESTL(remain.As32(), remain.As32())
	JZ(LabelRef("standalone_emitcopy2_lits_done"))
	o.emitRepeat("standalone_emitcopy2_lits", remain, retval, dstBase, LabelRef("standalone_emitcopy2_lits_done"))
	Label("standalone_emitcopy2_lits_done")
	Store(retval, ReturnIndex(0))
	RET()
}

func (o options) genEmitCopyLits3() {
	TEXT("emitCopyLits3", NOSPLIT, "func(dst, lits []byte, offset, length int) int")
	Doc("emitCopyLits3 writes a copy chunk and returns the number of bytes written.", "",
		"It assumes that:",
		"  dst has room for the encoded bytes and one more: 3-byte lengths are stored with 4 bytes",
		"  1 <= len(lits) && len(lits) <= 3",
		"  65536 <= offset && offset <= 2162687",
		"  4 <= length && length <= MaxBlockSize", "")
	Pragma("noescape")

	dstBase, offset, length, retval, nlits := GP64(), GP64(), GP64(), GP64(), GP64()

	//	i := 0
	XORQ(retval, retval)
	Load(Param("dst").Base(), dstBase)
	Load(Param("lits").Len(), nlits)
	Load(Param("offset"), offset)
	Load(Param("length"), length)
	o.emitCopy3("standalone_lits", length, offset, retval, dstBase, nlits, LabelRef("gen_emit_copy_lits_copylits"))
	Label("gen_emit_copy_lits_copylits")
	litBase := GP64()
	Load(Param("lits").Base(), litBase)
	o.genMemMoveVeryShort("standalone_emitcopy3_lits", dstBase, litBase, nlits, LabelRef("standalone_emitcopy3_lits_end"), 3)
	Label("standalone_emitcopy3_lits_end")

	ADDQ(nlits, retval)
	Store(retval, ReturnIndex(0))
	RET()
}

func (o options) emitCopy2(name string, length, offset, retval, dstBase reg.GPVirtual, end LabelRef) {
	// OPTME: Can be embedded in later ops...
	Comment("emitCopy2")
	LEAL(Mem{Base: offset.As32(), Disp: -64}, offset.As32()) // offset-=64
	LEAL(Mem{Base: length.As32(), Disp: -4}, length.As32())  // length-=4
	if !o.skipOutput {
		MOVW(offset.As16(), Mem{Base: dstBase, Disp: 1})
	}
	CMPL(length.As32(), U8(60))
	JBE(LabelRef("emit_copy2_0_" + name))
	storeval := GP64()
	LEAL(Mem{Base: length.As32(), Disp: -60}, storeval.As32()) // storeval = length-28
	CMPL(length.As32(), U32(60+256))
	JB(LabelRef("emit_copy2_1_" + name))
	CMPL(length.As32(), U32(60+65536))
	JB(LabelRef("emit_copy2_2_" + name))
	// 3 byte length
	if !o.skipOutput {
		MOVB(U8(63<<2|tagCopy2), Mem{Base: dstBase})
		MOVL(storeval.As32(), Mem{Base: dstBase, Disp: 3})
	}
	if retval != nil {
		ADDQ(U8(6), retval) // i+=6
	}
	ADDQ(U8(6), dstBase) // dst+=6
	JMP(end)

	// 2 byte length
	Label("emit_copy2_2_" + name)
	if !o.skipOutput {
		MOVB(U8(62<<2|tagCopy2), Mem{Base: dstBase})
		MOVW(storeval.As16(), Mem{Base: dstBase, Disp: 3})
	}
	if retval != nil {
		ADDQ(U8(5), retval) // i+=5
	}
	ADDQ(U8(5), dstBase) // dst+=5
	JMP(end)

	// 1 byte length
	Label("emit_copy2_1_" + name)
	if !o.skipOutput {
		MOVB(U8(61<<2|tagCopy2), Mem{Base: dstBase})
		MOVB(storeval.As8(), Mem{Base: dstBase, Disp: 3})
	}
	if retval != nil {
		ADDQ(U8(4), retval) // i+=4
	}
	ADDQ(U8(4), dstBase) // dst+=4
	JMP(end)

	// 0 byte length (length in tag)
	Label("emit_copy2_0_" + name)
	if !o.skipOutput {
		MOVL(U32(tagCopy2), storeval.As32())
		LEAL(Mem{Base: storeval, Index: length.As32(), Scale: 4}, storeval.As32())
		MOVB(storeval.As8(), Mem{Base: dstBase, Disp: 0})
	}
	if retval != nil {
		ADDQ(U8(3), retval) // i+=3
	}
	ADDQ(U8(3), dstBase) // dst+=3
	JMP(end)
}

func (o options) emitCopy3(name string, length, offset, retval, dstBase, lits reg.GPVirtual, end LabelRef) {
	Comment("emitCopy3")
	LEAL(Mem{Base: length.As32(), Disp: -4}, length.As32()) // length-=4
	assert(func(ok LabelRef) {
		CMPL(offset.As32(), U32(maxOffset))
		JBE(ok)
	})
	assert(func(ok LabelRef) {
		CMPL(offset.As32(), U32(minCopy3Offset))
		JAE(ok)
	})

	// encoded = uint32(offset-65536)<<11 | tagCopy3 | uint32(lits<<3)
	// Rather long dependency chain, but it takes a little before we use it.
	encoded := GP64().As32()
	if !o.skipOutput {
		LEAL(Mem{Base: offset, Disp: -minCopy3Offset}, encoded)
		SHLL(U8(11), encoded)
		if lits != nil {
			assert(func(ok LabelRef) {
				CMPL(lits.As32(), U8(3))
				JBE(ok)
			})
			// Shift up lits 3 bits
			LEAL(Mem{Base: encoded, Disp: tagCopy3 | 4, Index: lits, Scale: 8}, encoded)
		} else {
			ADDL(U8(tagCopy3|4), encoded)
		}
	}

	CMPL(length.As32(), U8(60))
	JBE(LabelRef("emit_copy3_0_" + name))
	storeval := GP64()
	LEAL(Mem{Base: length.As32(), Disp: -60}, storeval.As32()) // storeval = length-60
	CMPL(length.As32(), U32(60+256))
	JB(LabelRef("emit_copy3_1_" + name))
	CMPL(length.As32(), U32(60+65536))
	JB(LabelRef("emit_copy3_2_" + name))
	// 3 byte length
	if !o.skipOutput {
		ADDL(U32(63<<5), encoded)
		MOVL(encoded, Mem{Base: dstBase})
		MOVL(storeval.As32(), Mem{Base: dstBase, Disp: 4})
	}
	if retval != nil {
		ADDQ(U8(7), retval) // i+=7
	}
	ADDQ(U8(7), dstBase) // dst+=7
	JMP(end)

	// 2 byte length
	Label("emit_copy3_2_" + name)
	if !o.skipOutput {
		ADDL(U32(62<<5), encoded)
		MOVL(encoded, Mem{Base: dstBase})
		MOVW(storeval.As16(), Mem{Base: dstBase, Disp: 4})
	}
	if retval != nil {
		ADDQ(U8(6), retval) // i+=6
	}
	ADDQ(U8(6), dstBase) // dst+=6
	JMP(end)

	// 1 byte length
	Label("emit_copy3_1_" + name)
	if !o.skipOutput {
		ADDL(U32(61<<5), encoded)
		MOVL(encoded, Mem{Base: dstBase})
		MOVB(storeval.As8(), Mem{Base: dstBase, Disp: 4})
	}
	if retval != nil {
		ADDQ(U8(5), retval) // i+=5
	}
	ADDQ(U8(5), dstBase) // dst+=5
	JMP(end)

	// 0 byte length (length in tag)
	Label("emit_copy3_0_" + name)
	SHLL(U8(5), length.As32())
	ORL(length.As32(), encoded)
	if !o.skipOutput {
		MOVL(encoded, Mem{Base: dstBase})
	}
	if retval != nil {
		ADDQ(U8(4), retval) // i+=4
	}
	ADDQ(U8(4), dstBase) // dst+=4
	JMP(end)
}

// emitCopy can be used for inlining an emitCopy call.
// length is modified (and junk). dstBase is updated. retval is added to input.
// retval can be nil.
// lits can be nil - must be added by the caller.
// Will jump to end label when finished.
// Uses 2 GP registers.
func (o options) emitCopy(name string, length, offset, retval, dstBase reg.GPVirtual, end LabelRef) {
	Comment("emitCopy")

	assert(func(ok LabelRef) {
		CMPL(offset.As32(), U32(maxOffset))
		JBE(ok)
	})
	assert(func(ok LabelRef) {
		TESTL(offset.As32(), offset.As32())
		JNZ(ok)
	})
	assert(func(ok LabelRef) {
		CMPL(length.As32(), U8(1))
		JAE(ok)
	})
	if o.maxOffset > maxCopy2Offset {
		// if offset >= 65536 {
		CMPL(offset.As32(), U32(maxCopy2Offset))
		JBE(LabelRef("two_byte_offset_" + name))
		o.emitCopy3(name+"_emit3", length, offset, retval, dstBase, nil, end)
	}

	Label("two_byte_offset_" + name)
	// Offset no more than 2 bytes.

	// if offset > 1024 {
	CMPL(offset.As32(), U32(maxCopy1Offset))
	JA(LabelRef("two_byte_" + name))

	// if offset < 1024 {
	// if length < 15+4 {
	CMPL(length.As32(), U32(15+4))
	JAE(LabelRef("emit_one_longer_" + name))
	{
		// Emit as tag + 1 byte.
		if !o.skipOutput {
			tmp := GP64()
			LEAL(Mem{Base: offset.As32(), Disp: -1}, tmp.As32())
			SHLL(U8(6), tmp.As32())
			LEAL(Mem{Base: tmp.As32(), Index: length.As32(), Scale: 4, Disp: tagCopy1 - (4 << 2)}, tmp.As32())
			MOVW(tmp.As16(), Mem{Base: dstBase})
		}
		if retval != nil {
			ADDQ(U8(2), retval) // i+=2
		}
		ADDQ(U8(2), dstBase) // dst+=2
		JMP(end)
	}
	Label("emit_one_longer_" + name)
	// if length < 18+256 {
	CMPL(length.As32(), U32(18+256))
	JAE(LabelRef("emit_copy1_repeat_" + name))
	{
		// Emit as tag + 1 byte + 1 length.
		if !o.skipOutput {
			tmp := GP64()
			LEAL(Mem{Base: offset.As32(), Disp: -1}, tmp.As32())
			SHLL(U8(6), tmp.As32())
			LEAL(Mem{Base: tmp.As32(), Disp: 15<<2 | tagCopy1}, tmp.As32())
			MOVW(tmp.As16(), Mem{Base: dstBase})
			LEAL(Mem{Base: length.As32(), Disp: -18}, tmp.As32())
			MOVB(tmp.As8(), Mem{Base: dstBase, Disp: 2})
		}
		if retval != nil {
			ADDQ(U8(3), retval) // i+=3
		}
		ADDQ(U8(3), dstBase) // dst+=3
		JMP(end)
	}
	Label("emit_copy1_repeat_" + name)
	{
		// Emit as copy1 tag + repeat.
		// x := uint16(offset<<6) | uint16(14)<<2 | tagCopy1
		// binary.LittleEndian.PutUint16(dst, x)
		// return 2 + emitRepeat(dst[2:], length-18)
		if !o.skipOutput {
			tmp := GP64()
			LEAL(Mem{Base: offset.As32(), Disp: -1}, tmp.As32())
			SHLL(U8(6), tmp.As32())
			LEAL(Mem{Base: tmp.As32(), Disp: 14<<2 | tagCopy1}, tmp.As32())
			MOVW(tmp.As16(), Mem{Base: dstBase})
		}
		if retval != nil {
			ADDQ(U8(2), retval) // i+=2
		}
		ADDQ(U8(2), dstBase) // dst+=2
		SUBL(U8(18), length.As32())
		// length >= 256 here, so skip the one-byte check.
		o.emitRepeatLong("emit_copy1_do_repeat_"+name, length, retval, dstBase, end)
	}

	// Emit as 2 byte offset.
	Label("two_byte_" + name)
	o.emitCopy2(name+"_emit2", length, offset, retval, dstBase, end)
}

func (o options) emitCopy2WithLits(name string, length, offset, lits, retval, dstBase reg.GPVirtual) (remain reg.GPVirtual) {
	Comment("emitCopy2WithLits")
	if lits != nil {
		assert(func(ok LabelRef) {
			TESTL(lits.As32(), lits.As32())
			JNZ(ok)
		})
		assert(func(ok LabelRef) {
			CMPL(lits.As32(), U8(4))
			JBE(ok)
		})

	}
	assert(func(ok LabelRef) {
		CMPL(offset.As32(), U8(64))
		JAE(ok)
	})

	remain = GP64()
	tmp := GP64()
	XORQ(remain, remain)
	SUBL(U8(64), offset.As32())                             // offset -= 64
	LEAL(Mem{Base: length.As32(), Disp: -11}, tmp.As32())   // tmp = length-11 (to be remain)
	LEAL(Mem{Base: length.As32(), Disp: -4}, length.As32()) // length -= 4
	if !o.skipOutput {
		MOVW(offset.As16(), Mem{Base: dstBase, Disp: 1})
	}
	CMPL(length.As32(), U8(7))
	CMOVLGE(tmp.As32(), remain.As32())
	storeval := GP64()
	MOVQ(U32(7), storeval)
	CMOVLLT(length.As32(), storeval.As32())                                     // storeval = length to store
	LEAL(Mem{Base: lits, Index: storeval, Scale: 4, Disp: -1}, storeval.As32()) // lits-1 at bottom, add storeval above
	tmp = GP64()
	// Tag = 3
	MOVL(U32(3), tmp.As32())
	LEAL(Mem{Base: tmp, Index: storeval, Scale: 8}, storeval.As32()) // Shift up 3 bits
	if !o.skipOutput {
		MOVB(storeval.As8(), Mem{Base: dstBase, Disp: 0})
	}
	if retval != nil {
		ADDQ(U8(3), retval) // i+=3
	}
	ADDQ(U8(3), dstBase) // dst+=3
	return remain
}

// 1-4 bytes...
func (o options) genMemMoveVeryShort(name string, dst, src, length reg.GPVirtual, end LabelRef, max int) {
	Comment("genMemMoveVeryShort")

	if o.inputMargin >= 4 && o.outputMargin >= 4 {
		tmp := GP64()
		MOVL(Mem{Base: src}, tmp.As32())
		MOVL(tmp.As32(), Mem{Base: dst})
		JMP(end)
		return
	}
	name = strings.TrimSuffix(name, "_") + "_"
	AX, CX := GP64(), GP64()
	CMPQ(length, U8(3))
	JE(LabelRef(name + "move_3"))
	if max > 3 {
		JA(LabelRef(name + "move_4"))
	}
	Label(name + "move_1or2")
	MOVB(Mem{Base: src}, AX.As8())
	MOVB(Mem{Base: src, Disp: -1, Index: length, Scale: 1}, CX.As8())
	MOVB(AX.As8(), Mem{Base: dst})
	MOVB(CX.As8(), Mem{Base: dst, Disp: -1, Index: length, Scale: 1})
	JMP(end)

	Label(name + "move_3")
	MOVW(Mem{Base: src}, AX.As16())
	MOVB(Mem{Base: src, Disp: 2}, CX.As8())
	MOVW(AX.As16(), Mem{Base: dst})
	MOVB(CX.As8(), Mem{Base: dst, Disp: 2})
	JMP(end)

	if max > 3 {
		Label(name + "move_4")
		MOVL(Mem{Base: src}, AX.As32())
		MOVL(AX.As32(), Mem{Base: dst})
		JMP(end)
	}
}

// func memmove(to, from unsafe.Pointer, n uintptr)
// src and dst may not overlap.
// No passed registers are updated
// Length must be 1 -> 64 bytes
func (o options) genMemMoveShort(name string, dst, src, length reg.GPVirtual, end LabelRef, minMove int) {
	if o.skipOutput {
		JMP(end)
		return
	}
	Comment("genMemMoveShort")
	AX, CX := GP64(), GP64()
	name += "_memmove_"

	// Only enable if length can be 0.
	if false {
		TESTQ(length, length)
		JEQ(end)
	}
	assert(func(ok LabelRef) {
		CMPQ(length, U8(64))
		JBE(ok)
	})
	assert(func(ok LabelRef) {
		TESTQ(length, length)
		JNZ(ok)
	})
	margin := o.outputMargin
	if o.inputMargin < margin {
		margin = o.inputMargin
	}
	Commentf("margin: %d, min move: %d", margin, minMove)
	if minMove <= 4 {
		if margin <= 3 && minMove < 4 {
			CMPQ(length, U8(3))
			JB(LabelRef(name + "move_1or2"))
			JE(LabelRef(name + "move_3"))
		} else if margin >= 4 && margin < 8 {
			CMPQ(length, U8(4))
			JBE(LabelRef(name + "move_4"))
		}
	}
	if minMove <= 8 {
		if margin <= 15 {
			CMPQ(length, U8(8))
			if margin <= 7 {
				JBE(LabelRef(name + "move_4through8"))
			} else {
				JBE(LabelRef(name + "move_8"))
			}
		}
	}
	if minMove <= 16 {
		CMPQ(length, U8(16))
		JBE(LabelRef(name + "move_8through16"))
	}
	CMPQ(length, U8(32))
	JBE(LabelRef(name + "move_17through32"))
	if debug {
		CMPQ(length, U8(64))
		JBE(LabelRef(name + "move_33through64"))
		INT(U8(3))
	}
	JMP(LabelRef(name + "move_33through64"))

	// genMemMoveLong(name, dst, src, length, end)

	if margin <= 3 && minMove < 3 {
		Label(name + "move_1or2")
		MOVB(Mem{Base: src}, AX.As8())
		MOVB(Mem{Base: src, Disp: -1, Index: length, Scale: 1}, CX.As8())
		MOVB(AX.As8(), Mem{Base: dst})
		MOVB(CX.As8(), Mem{Base: dst, Disp: -1, Index: length, Scale: 1})
		JMP(end)

		Label(name + "move_3")
		MOVW(Mem{Base: src}, AX.As16())
		MOVB(Mem{Base: src, Disp: 2}, CX.As8())
		MOVW(AX.As16(), Mem{Base: dst})
		MOVB(CX.As8(), Mem{Base: dst, Disp: 2})
		JMP(end)
	}

	if margin >= 4 && margin < 8 && minMove <= 8 {
		// Use single move.
		Label(name + "move_4")
		MOVL(Mem{Base: src}, AX.As32())
		MOVL(AX.As32(), Mem{Base: dst})
		JMP(end)
	}

	if minMove <= 8 {
		if margin <= 15 {
			if margin <= 7 {
				Label(name + "move_4through8")
				MOVL(Mem{Base: src}, AX.As32())
				MOVL(Mem{Base: src, Disp: -4, Index: length, Scale: 1}, CX.As32())
				MOVL(AX.As32(), Mem{Base: dst})
				MOVL(CX.As32(), Mem{Base: dst, Disp: -4, Index: length, Scale: 1})
				JMP(end)
			} else {
				// Use single move.
				Label(name + "move_8")
				MOVQ(Mem{Base: src}, AX)
				MOVQ(AX, Mem{Base: dst})
				JMP(end)
			}
		}
	}

	if minMove <= 16 {
		PCALIGN(Imm(16))
		Label(name + "move_8through16")
		if margin < 16 {
			MOVQ(Mem{Base: src}, AX)
			MOVQ(Mem{Base: src, Disp: -8, Index: length, Scale: 1}, CX)
			MOVQ(AX, Mem{Base: dst})
			MOVQ(CX, Mem{Base: dst, Disp: -8, Index: length, Scale: 1})
			JMP(end)
		} else if o.scalarMove && !o.wideMove {
			// Same 16 bytes, as two GPR moves. klauspost's note below says
			// 2xGPR already matches 1xXMM here, so this costs nothing.
			MOVQ(Mem{Base: src}, AX)
			MOVQ(Mem{Base: src, Disp: 8}, CX)
			MOVQ(AX, Mem{Base: dst})
			MOVQ(CX, Mem{Base: dst, Disp: 8})
			JMP(end)
		} else {
			// We can always write 16 bytes.
			// 2xGPR is the same speed as 1xXMM
			X0 := XMM()
			MOVOU(Mem{Base: src}, X0)
			MOVOU(X0, Mem{Base: dst})
			JMP(end)
		}
	}

	if o.scalarMove {
		// Same head-block/tail-block shape as the SSE forms. Each call moves
		// 16 bytes: either as two GPR pairs, or -- under wideMove -- as one
		// 128-bit move, which is what the SSE original did and costs no GPRs
		// at all. That matters because these are inlined into encode loops
		// with little of amd64's 16-register file to spare. Each unit is
		// loaded then stored before the next is loaded, which is equivalent
		// here because scalarMove callers never overlap src and dst.
		pair := func(sdisp, ddisp int, useLen bool) {
			s := func(d int) Mem {
				if useLen {
					return Mem{Base: src, Disp: d, Index: length, Scale: 1}
				}
				return Mem{Base: src, Disp: d}
			}
			d := func(d int) Mem {
				if useLen {
					return Mem{Base: dst, Disp: d, Index: length, Scale: 1}
				}
				return Mem{Base: dst, Disp: d}
			}
			if o.wideMove {
				X := XMM()
				MOVOU(s(sdisp), X)
				MOVOU(X, d(ddisp))
				return
			}
			MOVQ(s(sdisp), AX)
			MOVQ(s(sdisp+8), CX)
			MOVQ(AX, d(ddisp))
			MOVQ(CX, d(ddisp+8))
		}

		Label(name + "move_17through32")
		pair(0, 0, false)
		pair(-16, -16, true)
		JMP(end)

		Label(name + "move_33through64")
		pair(0, 0, false)
		pair(16, 16, false)
		pair(-32, -32, true)
		pair(-16, -16, true)
		JMP(end)
		return
	}

	Label(name + "move_17through32")
	X0, X1, X2, X3 := XMM(), XMM(), XMM(), XMM()
	if margin >= 32 {
		// We always have enough for 2 x 16 bytes.
		MOVOU(Mem{Base: src}, X0)
		MOVOU(Mem{Base: src, Disp: 16}, X1)
		MOVOU(X0, Mem{Base: dst})
		MOVOU(X1, Mem{Base: dst, Disp: 16})
	} else {
		MOVOU(Mem{Base: src}, X0)
		MOVOU(Mem{Base: src, Disp: -16, Index: length, Scale: 1}, X1)
		MOVOU(X0, Mem{Base: dst})
		MOVOU(X1, Mem{Base: dst, Disp: -16, Index: length, Scale: 1})
	}
	JMP(end)

	Label(name + "move_33through64")
	MOVOU(Mem{Base: src}, X0)
	MOVOU(Mem{Base: src, Disp: 16}, X1)
	MOVOU(Mem{Base: src, Disp: -32, Index: length, Scale: 1}, X2)
	MOVOU(Mem{Base: src, Disp: -16, Index: length, Scale: 1}, X3)
	MOVOU(X0, Mem{Base: dst})
	MOVOU(X1, Mem{Base: dst, Disp: 16})
	MOVOU(X2, Mem{Base: dst, Disp: -32, Index: length, Scale: 1})
	MOVOU(X3, Mem{Base: dst, Disp: -16, Index: length, Scale: 1})
	JMP(end)
}

// func genMemMoveLong(to, from unsafe.Pointer, n uintptr)
// src and dst may not overlap.
// length must be >= 64 bytes. Is preserved.
// Uses 2 GP register, 16 SSE2 registers.
// All passed registers are preserved.
// Attempts to align dst writes.
func (o options) genMemMoveLong(name string, dst, src, length reg.GPVirtual, end LabelRef) {
	if o.skipOutput {
		JMP(end)
		return
	}
	Comment("genMemMoveLong")
	name += "large_"

	assert(func(ok LabelRef) {
		CMPQ(length, U8(64))
		JAE(ok)
	})

	if o.scalarMove {
		o.genMemMoveLongScalar(name, dst, src, length, end)
		return
	}

	// Store start and end for sse_tail
	Label(name + "forward_sse")
	X0, X1, X2, X3, X4, X5 := XMM(), XMM(), XMM(), XMM(), XMM(), XMM()

	MOVOU(Mem{Base: src}, X0)
	MOVOU(Mem{Base: src, Disp: 16}, X1)
	MOVOU(Mem{Base: src, Disp: -32, Index: length, Scale: 1}, X2)
	MOVOU(Mem{Base: src, Disp: -16, Index: length, Scale: 1}, X3)

	// forward (only)
	dstAlign := GP64()
	bigLoops := GP64()
	MOVQ(length, bigLoops)
	SHRQ(U8(5), bigLoops) // bigLoops = length / 32

	MOVQ(dst, dstAlign)
	ANDL(U32(31), dstAlign.As32())
	srcOff := GP64()
	MOVQ(U32(64), srcOff)
	SUBQ(dstAlign, srcOff)

	// Move 32 bytes/loop
	DECQ(bigLoops)
	JA(LabelRef(name + "forward_sse_loop_32"))

	// Can be moved inside loop for less regs.
	srcPos := GP64()
	LEAQ(Mem{Disp: -32, Base: src, Scale: 1, Index: srcOff}, srcPos)
	dstPos := GP64()
	LEAQ(Mem{Disp: -32, Base: dst, Scale: 1, Index: srcOff}, dstPos)

	PCALIGN(Imm(16))
	Label(name + "big_loop_back")

	MOVOU(Mem{Disp: 0, Base: srcPos}, X4)
	MOVOU(Mem{Disp: 16, Base: srcPos}, X5)

	MOVOA(X4, Mem{Disp: 0, Base: dstPos})
	MOVOA(X5, Mem{Disp: 16, Base: dstPos})
	ADDQ(U8(32), dstPos)
	ADDQ(U8(32), srcPos)
	ADDQ(U8(32), srcOff) // This could be outside the loop, but we lose a reg if we do.
	DECQ(bigLoops)
	JNA(LabelRef(name + "big_loop_back"))

	Label(name + "forward_sse_loop_32")
	MOVOU(Mem{Disp: -32, Base: src, Scale: 1, Index: srcOff}, X4)
	MOVOU(Mem{Disp: -16, Base: src, Scale: 1, Index: srcOff}, X5)
	MOVOA(X4, Mem{Disp: -32, Base: dst, Scale: 1, Index: srcOff})
	MOVOA(X5, Mem{Disp: -16, Base: dst, Scale: 1, Index: srcOff})
	ADDQ(U8(32), srcOff)
	CMPQ(length, srcOff)
	JAE(LabelRef(name + "forward_sse_loop_32"))

	// sse_tail patches up the beginning and end of the transfer.
	MOVOU(X0, Mem{Base: dst, Disp: 0})
	MOVOU(X1, Mem{Base: dst, Disp: 16})
	MOVOU(X2, Mem{Base: dst, Disp: -32, Index: length, Scale: 1})
	MOVOU(X3, Mem{Base: dst, Disp: -16, Index: length, Scale: 1})

	JMP(end)
	return
}

// genMemMoveLongScalar is the scalarMove form of the long copies: a forward
// loop plus a trailing block laid over whatever the loop already wrote.
//
// The SSE genMemMoveLong stages the first and last 32 bytes in XMM before its
// loop so it can align the destination writes in between. Nothing about that
// snapshot is load-bearing for correctness -- every caller that reaches it has
// already established that the source cannot overlap the destination
// (genEncodeBlockAsm copies literals between two buffers; genDecodeLoop only
// branches to _copy_long once offset >= length, which puts the source region
// entirely before the destination). Dropping the alignment attempt therefore
// only forgoes an optimization, and one tuned for x86 write buffers at that.
//
// This is also correct for genMemMoveLong64's callers, which do overlap: they
// guarantee offset >= 64, and the block moved per iteration is at most 32, so
// each iteration's reads land entirely within bytes an earlier iteration
// already finished writing. That is the same forward-copy argument the SSE
// genMemMoveLong64 relies on -- it has no snapshot either.
//
// Flags are kept simple on purpose: the loop's branch reads a CMPQ that
// immediately precedes it, rather than the SSE form's DECQ-preserves-CF trick.
// Register pressure is the binding constraint here, not instruction count.
// avo allocates against amd64's 16 GPRs, and these helpers are inlined into
// encode loops that already hold most of them live -- which is the real reason
// the SSE form parks its 64 bytes of head/tail in XMM registers. So this moves
// two registers' worth per iteration and reuses the same two throughout.
func (o options) genMemMoveLongScalar(name string, dst, src, length reg.GPVirtual, end LabelRef) {
	unit := 8
	if o.wideMove {
		unit = 16
	}
	block := 2 * unit

	var r0, r1 reg.Register
	if o.wideMove {
		r0, r1 = XMM(), XMM()
	} else {
		r0, r1 = GP64(), GP64()
	}
	mov := func(from, to Op) {
		if o.wideMove {
			MOVOU(from, to)
			return
		}
		MOVQ(from, to)
	}
	at := func(base reg.GPVirtual, disp int, useLen bool) Mem {
		if useLen {
			return Mem{Base: base, Disp: disp, Index: length, Scale: 1}
		}
		return Mem{Base: base, Disp: disp}
	}

	srcPos, dstPos, remain := GP64(), GP64(), GP64()
	MOVQ(src, srcPos)
	MOVQ(dst, dstPos)
	MOVQ(length, remain)

	PCALIGN(Imm(16))
	Label(name + "big_loop_back")
	mov(at(srcPos, 0, false), r0)
	mov(at(srcPos, unit, false), r1)
	mov(r0, at(dstPos, 0, false))
	mov(r1, at(dstPos, unit, false))
	ADDQ(U8(block), srcPos)
	ADDQ(U8(block), dstPos)
	SUBQ(U8(block), remain)
	CMPQ(remain, U8(block))
	JAE(LabelRef(name + "big_loop_back"))

	// Fewer than block bytes are left. Copy the final block outright, over the
	// tail of what the loop already wrote. length >= 64 >= block, so this stays
	// in bounds.
	mov(at(src, -block, true), r0)
	mov(at(src, -unit, true), r1)
	mov(r0, at(dst, -block, true))
	mov(r1, at(dst, -unit, true))
	JMP(end)
}

// genMemMoveLong64 copies regions of at least 64 bytes.
// src and dst may not overlap by less than 64 bytes.
// length must be >= 64 bytes. Is preserved.
// All passed registers are preserved.
func (o options) genMemMoveLong64(name string, dst, src, length reg.GPVirtual, end LabelRef) {
	if o.skipOutput {
		JMP(end)
		return
	}
	Comment("genMemMoveLong")
	name += "large_"

	assert(func(ok LabelRef) {
		CMPQ(length, U8(64))
		JAE(ok)
	})

	if o.scalarMove {
		// Unlike genMemMoveLong's callers, these do overlap. See the note on
		// genMemMoveLongScalar for why a forward copy is still correct given
		// the 64-byte minimum separation this function's contract requires.
		o.genMemMoveLongScalar(name, dst, src, length, end)
		return
	}

	// We do purely unaligned copied.
	// Modern processors doesn't seems to care,
	// and one of the addresses will most often be unaligned anyway.
	X0, X1, X2, X3 := XMM(), XMM(), XMM(), XMM()

	// forward (only)
	bigLoops := GP64()
	MOVQ(length, bigLoops)
	SHRQ(U8(6), bigLoops) // bigLoops = length / 64

	srcPos, dstPos, remain := GP64(), GP64(), GP64()
	MOVQ(src, srcPos)
	MOVQ(dst, dstPos)
	MOVQ(length, remain)

	PCALIGN(Imm(16))
	Label(name + "big_loop_back")
	MOVOU(Mem{Disp: 0, Base: srcPos}, X0)
	MOVOU(Mem{Disp: 16, Base: srcPos}, X1)
	MOVOU(Mem{Disp: 32, Base: srcPos}, X2)
	MOVOU(Mem{Disp: 48, Base: srcPos}, X3)
	MOVOU(X0, Mem{Disp: 0, Base: dstPos})
	MOVOU(X1, Mem{Disp: 16, Base: dstPos})
	MOVOU(X2, Mem{Disp: 32, Base: dstPos})
	MOVOU(X3, Mem{Disp: 48, Base: dstPos})
	ADDQ(U8(64), dstPos)
	ADDQ(U8(64), srcPos)
	SUBQ(U8(64), remain)
	JZ(end)
	DECQ(bigLoops)
	JNZ(LabelRef(name + "big_loop_back"))

	TESTQ(remain, remain)
	JZ(end)

	// We have 1 -> 63 remaining, but we can overwrite in the earlier part.
	MOVOU(Mem{Base: srcPos, Disp: -64, Index: remain, Scale: 1}, X0)
	MOVOU(Mem{Base: srcPos, Disp: -48, Index: remain, Scale: 1}, X1)
	MOVOU(Mem{Base: srcPos, Disp: -32, Index: remain, Scale: 1}, X2)
	MOVOU(Mem{Base: srcPos, Disp: -16, Index: remain, Scale: 1}, X3)
	MOVOU(X0, Mem{Base: dstPos, Disp: -64, Index: remain, Scale: 1})
	MOVOU(X1, Mem{Base: dstPos, Disp: -48, Index: remain, Scale: 1})
	MOVOU(X2, Mem{Base: dstPos, Disp: -32, Index: remain, Scale: 1})
	MOVOU(X3, Mem{Base: dstPos, Disp: -16, Index: remain, Scale: 1})

	JMP(end)
	return
}

// genMatchLen generates standalone matchLen.
func (o options) genMatchLen() {
	TEXT("matchLen", NOSPLIT, "func(a, b []byte) int")
	Doc("matchLen returns how many bytes match in a and b", "",
		"It assumes that:",
		"  len(a) <= len(b)", "")
	Pragma("noescape")

	aBase, bBase, length := GP64(), GP64(), GP64()

	Load(Param("a").Base(), aBase)
	Load(Param("b").Base(), bBase)
	Load(Param("a").Len(), length)
	l := o.matchLen("standalone", aBase, bBase, length, nil, LabelRef("gen_match_len_end"))
	Label("gen_match_len_end")
	if o.avx2 {
		VZEROUPPER()
	}
	Store(l.As64(), ReturnIndex(0))
	RET()
}

// matchLen returns the number of matching bytes of a and b.
// len is the maximum number of bytes to match.
// Will jump to end when done and returns the length.
// Uses 2 GP registers.
func (o options) matchLen(name string, a, b, len, dst reg.GPVirtual, end LabelRef) reg.GPVirtual {
	Comment("matchLen")
	tmp := GP64()
	var matched reg.Register
	if dst != nil {
		matched = dst.As32()
	} else {
		dst = GP64()
		matched = dst.As32()
	}
	XORL(matched, matched)
	if o.avx2 {
		// Not faster...
		o.matchLenAVX2(name+"Avx2", a, b, len, LabelRef("avx2_continue_"+name), end, dst)
	}
	Label("avx2_continue_" + name)

	JMP(LabelRef("matchlen_loop_16_entry_" + name))
	PCALIGN(Imm(16))
	Label("matchlen_loopback_16_" + name)
	tmp2 := GP64()
	MOVQ(Mem{Base: a, Index: matched, Scale: 1}, tmp)
	MOVQ(Mem{Base: a, Index: matched, Scale: 1, Disp: 8}, tmp2)
	XORQ(Mem{Base: b, Index: matched, Scale: 1}, tmp)
	JNZ(LabelRef("matchlen_bsf_8_" + name))
	XORQ(Mem{Base: b, Index: matched, Scale: 1, Disp: 8}, tmp2)
	JNZ(LabelRef("matchlen_bsf_16" + name))
	// All 8 byte matched, update and loop.
	LEAL(Mem{Base: len, Disp: -16}, len.As32())
	LEAL(Mem{Base: matched, Disp: 16}, matched)

	Label("matchlen_loop_16_entry_" + name)
	CMPL(len.As32(), U8(16))
	JAE(LabelRef("matchlen_loopback_16_" + name))
	JMP(LabelRef("matchlen_match8_" + name))

	PCALIGN(Imm(16))
	Label("matchlen_bsf_16" + name)
	// Not all match.
	TZCNTQ(tmp2, tmp2)

	SARQ(U8(3), tmp2)
	LEAL(Mem{Base: matched, Index: tmp2, Scale: 1, Disp: 8}, matched)
	JMP(end)

	Label("matchlen_match8_" + name)
	CMPL(len.As32(), U8(8))
	JB(LabelRef("matchlen_match4_" + name))
	MOVQ(Mem{Base: a, Index: matched, Scale: 1}, tmp)
	XORQ(Mem{Base: b, Index: matched, Scale: 1}, tmp)
	JNZ(LabelRef("matchlen_bsf_8_" + name))
	// All 8 byte matched, update and loop.
	LEAL(Mem{Base: len, Disp: -8}, len.As32())
	LEAL(Mem{Base: matched, Disp: 8}, matched)
	JMP(LabelRef("matchlen_match4_" + name))

	PCALIGN(Imm(16))
	Label("matchlen_bsf_8_" + name)
	// Not all match.
	TZCNTQ(tmp, tmp)
	// tmp is the number of bits that matched.
	SARQ(U8(3), tmp)
	ADDL(tmp.As32(), matched)
	JMP(end)

	// Less than 8 bytes left.
	// Test 4 bytes...
	Label("matchlen_match4_" + name)
	CMPL(len.As32(), U8(4))
	JB(LabelRef("matchlen_match2_" + name))
	MOVL(Mem{Base: a, Index: matched, Scale: 1}, tmp.As32())
	CMPL(Mem{Base: b, Index: matched, Scale: 1}, tmp.As32())
	JNE(LabelRef("matchlen_match2_" + name))
	LEAL(Mem{Base: len.As32(), Disp: -4}, len.As32())
	LEAL(Mem{Base: matched, Disp: 4}, matched)

	// Test 2 bytes...
	Label("matchlen_match2_" + name)
	CMPL(len.As32(), U8(1))
	// If we don't have 1, branch appropriately
	JE(LabelRef("matchlen_match1_" + name))
	JB(end)
	// 2 or 3
	MOVW(Mem{Base: a, Index: matched, Scale: 1}, tmp.As16())
	CMPW(Mem{Base: b, Index: matched, Scale: 1}, tmp.As16())
	JNE(LabelRef("matchlen_match1_" + name))
	LEAL(Mem{Base: matched, Disp: 2}, matched)
	SUBL(U8(2), len.As32())
	JZ(end)

	// Test 1 byte...
	Label("matchlen_match1_" + name)
	MOVB(Mem{Base: a, Index: matched, Scale: 1}, tmp.As8())
	CMPB(Mem{Base: b, Index: matched, Scale: 1}, tmp.As8())
	JNE(end)
	LEAL(Mem{Base: matched, Disp: 1}, matched)
	JMP(end)
	return dst
}

// matchLen returns the number of matching bytes of a and b.
// len is the maximum number of bytes to match.
// Will jump to end when done and returns the length.
// Uses 3 GP registers.
// It is better on longer matches.
func (o options) matchLenAVX2(name string, a, b, len reg.GPVirtual, cont, end LabelRef, dst reg.GPVirtual) {
	Comment("matchLenAVX2")

	equalMaskBits := GP64()
	Label(name + "loop")
	{
		CMPQ(len, U8(32))
		JB(cont)
		Comment("load 32 bytes into YMM registers")
		adata := YMM()
		bdata := YMM()
		equalMaskBytes := YMM()
		VMOVDQU(Mem{Base: a}, adata)
		VMOVDQU(Mem{Base: b}, bdata)
		Comment("compare bytes in adata and bdata, like 'bytewise XNOR'",
			"if the byte is the same in adata and bdata, VPCMPEQB will store 0xFF in the same position in equalMaskBytes")
		VPCMPEQB(adata, bdata, equalMaskBytes)
		Comment("like convert byte to bit, store equalMaskBytes into general reg")
		VPMOVMSKB(equalMaskBytes, equalMaskBits.As32())
		CMPL(equalMaskBits.As32(), U32(0xffffffff))
		JNE(LabelRef(name + "cal_prefix"))
		ADDQ(U8(32), a)
		ADDQ(U8(32), b)
		ADDL(U8(32), dst.As32())
		SUBQ(U8(32), len)
		JZ(end)
		JMP(LabelRef(name + "loop"))
	}

	Label(name + "cal_prefix")
	{
		NOTQ(equalMaskBits)
		TZCNTQ(equalMaskBits, equalMaskBits)
		ADDL(equalMaskBits.As32(), dst.As32())
	}
	JMP(end)
	return
}

// decDict selects a decoder of MinLZ blocks that use a dictionary, of type 3, or of type 5 with book (SPEC_DICT.md 2).
type decDict struct {
	// book decodes repeat length values 25-28 as entries of the phrase book (SPEC_DICT.md 2.5).
	book bool
	// reloc keeps the content in its own buffer and decodes to dst[0:]. Copies that reach before the block read
	// the content, without a branch, as blocks small enough for this mix copies from the content and the block.
	reloc bool

	// Frame slots, which the arm64 lowering keeps in registers. The loops have none left on amd64.
	bookBase, dir      Mem // the phrase book bytes and its directory
	contLen, contDelta Mem // the length of the content, and its end minus the block start
	rest               Mem // what is left of a copy from the content into the block
}

func (o options) genDecodeBlockAsm(name string, dd *decDict) {
	sig, doc := "func(dst, src []byte) int", []string{name + " decodes a non-empty src to a guaranteed-large-enough dst.",
		"It assumes that the varint-encoded length of the decompressed bytes has already been read."}
	if dd != nil {
		typ, book := "3", ""
		if dd.book {
			typ, book = "5", ", book *byte, dir *[65536]uint32"
		}
		if dd.reloc {
			sig = "func(dst, src, cont []byte, offset int" + book + ") int"
			doc = []string{name + " decodes src, a MinLZ block of type " + typ + " after its header, to dst,",
				"with the content of the dictionary in cont, which needs 64 readable bytes after it."}
		} else {
			sig = "func(dst, src []byte, d0, offset int" + book + ") int"
			doc = []string{name + " decodes src, a MinLZ block of type " + typ + " after its header, to dst[d0:],",
				"after the content of the dictionary in dst[:d0]."}
		}
		doc = append(doc, "The repeat offset starts at offset.")
		if dd.book {
			doc = append(doc, "Entry e of the phrase book is the dir[e]>>24 bytes at book[dir[e]&(1<<24-1)],",
				"which need 64 readable bytes after them.")
		}
	}
	TEXT(name, 0, sig)
	Doc(append(doc, "")...)
	Pragma("noescape")
	dstBase := Load(Param("dst").Base(), GP64())
	dstLen := Load(Param("dst").Len(), GP64())
	srcBase := Load(Param("src").Base(), GP64())
	srcLen := Load(Param("src").Len(), GP64())
	dst := GP64()
	dstPos := GP64()
	if dd == nil || dd.reloc {
		MOVQ(dstBase, dst)
		XORQ(dstPos, dstPos)
	} else {
		// Positions count from the start of the content, so the offset checks reject copies before it.
		Load(Param("d0"), dstPos)
		LEAQ(Mem{Base: dstBase, Index: dstPos, Scale: 1}, dst)
	}

	src := GP64()
	MOVQ(srcBase, src)

	offset := GP64()
	if dd == nil {
		MOVQ(U32(1), offset)
	} else {
		Load(Param("offset"), offset)
	}

	srcEnd, dstEnd := GP64(), GP64()
	LEAQ(Mem{Base: dstBase, Index: dstLen, Scale: 1, Disp: 0}, dstEnd)
	LEAQ(Mem{Base: srcBase, Index: srcLen, Scale: 1, Disp: 0}, srcEnd)

	if dd != nil && dd.book {
		dd.bookBase, dd.dir = AllocLocal(8), AllocLocal(8)
		MOVQ(Load(Param("book"), GP64()), dd.bookBase)
		MOVQ(Load(Param("dir"), GP64()), dd.dir)
	}
	if dd != nil && dd.reloc {
		dd.contLen, dd.contDelta, dd.rest = AllocLocal(8), AllocLocal(8), AllocLocal(8)
		cont, cl := Load(Param("cont").Base(), GP64()), Load(Param("cont").Len(), GP64())
		MOVQ(cl, dd.contLen)
		ADDQ(cl, cont)
		SUBQ(dstBase, cont)
		MOVQ(cont, dd.contDelta)
	}

	if o.ignoreMargins {
		o.genDecodeLoop(name, dstEnd, srcEnd, dst, src, offset, dstPos, dd)
	} else {
		// Do decode with big margins first.
		// When done switch to a version with no margins.
		o.outputMargin = 20
		o.inputMargin = 20
		o.genDecodeLoop(name+"_fast", dstEnd, srcEnd, dst, src, offset, dstPos, dd)

		o.outputMargin = 0
		o.inputMargin = 0
		o.genDecodeLoop(name+"_remain", dstEnd, srcEnd, dst, src, offset, dstPos, dd)
	}

	// END
	Label("end")
	// Validate output length
	// Reload input, so we don't need to have the registers live while decoding.
	srcBase = Load(Param("src").Base(), GP64())
	srcLen = Load(Param("src").Len(), GP64())
	dstBase = Load(Param("dst").Base(), GP64())
	dstLen = Load(Param("dst").Len(), GP64())

	wantDst, wantSrc := GP64(), GP64()
	LEAQ(Mem{Base: dstBase, Index: dstLen, Scale: 1}, wantDst)
	LEAQ(Mem{Base: srcBase, Index: srcLen, Scale: 1}, wantSrc)

	CMPQ(dst, wantDst)
	JNE(LabelRef("corrupt"))
	CMPQ(src, wantSrc)
	JNE(LabelRef("corrupt"))
	ret, _ := ReturnIndex(0).Resolve()
	MOVQ(U32(0), ret.Addr)
	RET()

	Label("corrupt")
	MOVQ(U32(1), ret.Addr)
	RET()
}

func (o options) genDecodeLoop(name string, dstEnd, srcEnd reg.Register, dst, src, offset, dstPos reg.GPVirtual, dd *decDict) {
	book, reloc := dd != nil && dd.book, dd != nil && dd.reloc
	var dstLimit, srcLimit Op

	// If we need to reduce GP, this can save up to 2 registers with marginal impact.
	const reduceGP = 0
	if o.inputMargin > 0 && !o.ignoreMargins {
		if reduceGP >= 2 {
			srcLimit = AllocLocal(8)
			tmp := GP64()
			LEAQ(Mem{Base: srcEnd, Disp: -o.inputMargin}, tmp)
			MOVQ(tmp, srcLimit)
		} else {
			srcLimit = GP64()
			LEAQ(Mem{Base: srcEnd, Disp: -o.inputMargin}, srcLimit)
		}
	} else {
		srcLimit = srcEnd
	}
	if o.outputMargin > 0 && !o.ignoreMargins {
		if reduceGP >= 1 {
			dstLimit = AllocLocal(8)
			tmp := GP64()
			LEAQ(Mem{Base: dstEnd, Disp: -o.outputMargin}, tmp)
			MOVQ(tmp, dstLimit)
		} else {
			dstLimit = GP64()
			LEAQ(Mem{Base: dstEnd, Disp: -o.outputMargin}, dstLimit)
		}
	} else {
		dstLimit = dstEnd
	}

	// Helpers
	testSrcDst := func(length reg.GP, disp int) {
		tmpSrc := GP64()
		tmpDst := GP64()
		LEAQ(Mem{Base: src, Index: length.As64(), Scale: 1, Disp: disp}, tmpSrc)
		LEAQ(Mem{Base: dst, Index: length.As64(), Scale: 1, Disp: disp}, tmpDst)
		CMPQ(tmpSrc, srcEnd)
		JA(LabelRef("corrupt"))
		CMPQ(tmpDst, dstEnd)
		JA(LabelRef("corrupt"))
	}
	// offset is optional
	testSrc := func(offset reg.GP) {
		if offset == nil {
			CMPQ(src, srcEnd)
			JA(LabelRef("corrupt"))
			return
		}
		tmpSrc := GP64()
		LEAQ(Mem{Base: src, Index: offset.As64(), Scale: 1}, tmpSrc)
		CMPQ(tmpSrc, srcEnd)
		JA(LabelRef("corrupt"))
	}
	testDstRel := func(offset reg.GP) {
		if offset == nil {
			CMPQ(dst, dstEnd)
			JA(LabelRef("corrupt"))
			return
		}
		tmpDst := GP64()
		LEAQ(Mem{Base: dst, Index: offset.As64(), Scale: 1}, tmpDst)
		CMPQ(tmpDst, dstEnd)
		JA(LabelRef("corrupt"))
	}

	_ = testSrc
	_ = testSrcDst

	// preload the copy value.
	// improvement seems quite minimal, but there.
	preloadCopyVal := o.inputMargin > 4

	// Whether this is a benefit remains undecided.
	alwaysLits := o.inputMargin > 10

	tag := GP64()   // Only tag
	value := GP64() // Only value

	prefetch := o.inputMargin > 11
	loopFinished := func() {
		if prefetch {
			// We already loaded the next input byte.
			MOVQ(tag, value)
			SHRQ(U8(2), value)
			CMPQ(src, srcLimit)
			JB(LabelRef(name + "_loop_nofetch"))
			JMP(LabelRef(name + "_end_copy"))
		} else {
			JMP(LabelRef(name + "_loop"))
		}
	}

	// LOOP
	if !prefetch {
		// Triggers https://github.com/golang/go/issues/74648
		// PCALIGN(Imm(16))
	}
	Label(name + "_loop")
	CMPQ(src, srcLimit)
	JAE(LabelRef(name + "_end_copy"))
	MOVBQZX(Mem{Base: src}, tag)
	MOVQ(tag, value)
	SHRQ(U8(2), value)

	if prefetch {
		PCALIGN(Imm(16))
		Label(name + "_loop_nofetch")
	}
	// Entries can be empty, so blocks of type 5 can go on after the output is full.
	// Without margins, every operation checks the room it needs.
	endAtDst := !book || o.outputMargin > 0
	// Check destination
	if endAtDst {
		CMPQ(dst, dstLimit)
		JAE(LabelRef(name + "_end_copy"))
	}

	Label(name + "_dst_ok")
	// if input&3 == 0 {literals}
	ANDQ(U8(0x3), tag)
	JNZ(LabelRef(name + "_copy"))
	// TAG 00 Literals
	length := GP64()
	PCALIGN(Imm(16))
	Label(name + "_lits")
	{
		MOVL(value.As32(), length.As32())
		SHRL(U8(1), length.As32())
		CMPL(value.As32(), U8(29<<1)) // Check value due to latency.
		JB(LabelRef(name + "_lit_0")) // 0 -> 28
		CMPL(length.As32(), U8(30))
		if o.inputMargin >= 3 {
			// CMOV between 1/2 bytes
			tmp, twoLen, toAdd := GP64(), GP64(), GP64()
			MOVBQZX(Mem{Base: src, Disp: 1}, length)
			MOVWQZX(Mem{Base: src, Disp: 1}, twoLen)
			JA(LabelRef(name + "_lit_3")) // unlikely - jump can be placed earlier.
			MOVQ(U32(2), toAdd)
			MOVQ(U32(3), tmp)
			CMOVQEQ(tmp, toAdd)
			CMOVLEQ(twoLen.As32(), length.As32())
			ADDQ(toAdd, src)
			JMP(LabelRef(name + "_litcopy_long"))
		} else {
			JEQ(LabelRef(name + "_lit_2")) // 30
			JA(LabelRef(name + "_lit_3"))  //  31

			// length must be 29.
			// Label(name + "_lit_1")
			{
				// 30 + 1 byte literals
				if o.inputMargin < 2 {
					ADDQ(U8(2), src)
					testSrc(nil)
					MOVBQZX(Mem{Base: src, Disp: -1}, length)
				} else {
					MOVBQZX(Mem{Base: src, Disp: 1}, length)
					ADDQ(U8(2), src)
				}
				JMP(LabelRef(name + "_litcopy_long"))
			}
			// Literal length 2
			Label(name + "_lit_2")
			{
				// 30 + 2 bytes literals
				if o.inputMargin < 3 {
					ADDQ(U8(3), src)
					testSrc(nil)
					MOVWQZX(Mem{Base: src, Disp: -2}, length)
				} else {
					MOVWQZX(Mem{Base: src, Disp: 1}, length)
					ADDQ(U8(3), src)
				}
				JMP(LabelRef(name + "_litcopy_long"))
			}
		}
		// 1 - > 29 literals
		PCALIGN(Imm(16))
		Label(name + "_lit_0")
		{
			INCQ(src)
			INCL(length.As32()) // length++

			// Check if repeat...
			BTL(U8(0), value.As32())
			if book {
				JC(LabelRef(name + "_repeat"))
			} else {
				JC(LabelRef(name + "_copy_exec_short"))
			}

			testDstRel(length)
			testSrc(length)
			// We have to tweak input margin, since we haven't checked it since reading the tag
			o.inputMargin--
			o.genMemMoveShort(name+"_lit_0_copy", dst, src, length, LabelRef(name+"_litcopy_done"), 1)
			o.inputMargin++
		}
		if book {
			// Repeat length values 25-28, so length 26-29, are entries (SPEC_DICT.md 2.5).
			// They don't change the repeat offset.
			Label(name + "_repeat")
			CMPL(length.As32(), U8(26))
			JB(LabelRef(name + "_copy_exec_short"))
			e, lits := GP64(), GP64()
			CMPL(length.As32(), U8(28))
			JAE(LabelRef(name + "_entry_2"))
			if o.inputMargin < 2 {
				INCQ(src)
				testSrc(nil)
				MOVBLZX(Mem{Base: src, Disp: -1}, e.As32())
			} else {
				MOVBLZX(Mem{Base: src}, e.As32())
				INCQ(src)
			}
			CMPL(length.As32(), U8(27))
			JEQ(LabelRef(name + "_entry"))
			MOVL(e.As32(), lits.As32())
			SHRL(U8(6), lits.As32())
			ANDL(U8(63), e.As32())
			JMP(LabelRef(name + "_entry_lits"))

			Label(name + "_entry_2")
			if o.inputMargin < 3 {
				ADDQ(U8(2), src)
				testSrc(nil)
				MOVWLZX(Mem{Base: src, Disp: -2}, e.As32())
			} else {
				MOVWLZX(Mem{Base: src}, e.As32())
				ADDQ(U8(2), src)
			}
			CMPL(length.As32(), U8(29))
			JEQ(LabelRef(name + "_entry"))
			MOVL(e.As32(), lits.As32())
			SHRL(U8(14), lits.As32())
			ANDL(U32(1<<14-1), e.As32())

			// The entry can be shorter than the 4 bytes stored, so they are only stored inside the margins.
			Label(name + "_entry_lits")
			INCL(lits.As32())
			if o.inputMargin < 3+4 || o.outputMargin < 4 {
				testSrcDst(lits, 0)
				o.genMemMoveVeryShort(name+"_entry_litcopy", dst, src, lits, LabelRef(name+"_entry_lits_done"), 4)
			} else {
				tmp := GP64()
				MOVL(Mem{Base: src}, tmp.As32())
				MOVL(tmp.As32(), Mem{Base: dst})
			}
			Label(name + "_entry_lits_done")
			ADDQ(lits, src)
			ADDQ(lits, dst)
			ADDQ(lits, dstPos)

			// dir holds the offset of each entry in book, or'ed with its length<<24, which is 0 from the count up.
			Label(name + "_entry")
			tmp := GP64()
			MOVQ(dd.dir, tmp)
			MOVL(Mem{Base: tmp, Index: e, Scale: 4}, e.As32())
			MOVL(e.As32(), length.As32())
			SHRL(U8(24), length.As32())
			ANDL(U32(1<<24-1), e.As32())
			ADDQ(dd.bookBase, e)
			// Where 64 bytes fit, copy them all: the rest of the block writes over the bytes after the entry.
			LEAQ(Mem{Base: dst, Disp: 64}, tmp)
			CMPQ(tmp, dstEnd)
			JA(LabelRef(name + "_entry_exact"))
			if prefetch {
				MOVBQZX(Mem{Base: src}, tag)
			}
			X := []reg.VecVirtual{XMM(), XMM(), XMM(), XMM()}
			for i, x := range X {
				MOVOU(Mem{Base: e, Disp: 16 * i}, x)
			}
			for i, x := range X {
				MOVOU(x, Mem{Base: dst, Disp: 16 * i})
			}
			JMP(LabelRef(name + "_copy_done"))

			Label(name + "_entry_exact")
			testDstRel(length)
			if prefetch {
				MOVBQZX(Mem{Base: src}, tag)
			}
			TESTL(length.As32(), length.As32())
			JZ(LabelRef(name + "_copy_done"))
			exact := o
			exact.inputMargin, exact.outputMargin = 0, 0
			exact.genMemMoveShort(name+"_entry", dst, e, length, LabelRef(name+"_copy_done"), 1)
		}
		// Literal length 3
		// 30 + 3 bytes literals
		Label(name + "_lit_3")
		{
			if o.inputMargin < 4 {
				ADDQ(U8(4), src)
				testSrc(nil)
				MOVL(Mem{Base: src, Disp: -4}, length.As32())
			} else {
				MOVL(Mem{Base: src, Disp: 0}, length.As32())
				ADDQ(U8(4), src)
			}
			SHRL(U8(8), length.As32())
			if debug {
				CMPL(length.As32(), U32((8<<20)-30))
				JA(LabelRef("corrupt"))
			}
			JMP(LabelRef(name + "_litcopy_long"))
		}

		Label(name + "_litcopy_long")
		{
			LEAQ(Mem{Base: length, Disp: 30}, length) // length += 30
			// Go to repeat
			BTL(U8(0), value.As32())
			JC(LabelRef(name + "_copy_exec"))

			// Literals
			testDstRel(length)
			testSrc(length)
			CMPL(length.As32(), U8(64))
			JBE(LabelRef(name + "_litcopy_short_reduced"))
			o.genMemMoveLong(name+"_litcopy_long", dst, src, length, LabelRef(name+"_litcopy_done"))
		}
		Label(name + "_litcopy_short_reduced")
		{
			// We have read up to 4 bytes, so we must reduce the input margin by 5.
			o.inputMargin -= 4
			o.genMemMoveShort(name+"_lit_longer_copy", dst, src, length, LabelRef(name+"_litcopy_done"), 30)
			o.inputMargin += 4
		}

		Label(name + "_litcopy_done")
		{
			ADDQ(length, src)
			ADDQ(length, dst)
			ADDQ(length, dstPos)
			{
				// Inline since branch prediction stats are different due to just emitting lits.
				CMPQ(src, srcLimit)
				JAE(LabelRef(name + "_end_done"))
				MOVBQZX(Mem{Base: src}, tag)
				MOVQ(tag, value)
				SHRQ(U8(2), value)

				// Check destination
				if endAtDst {
					CMPQ(dst, dstLimit)
					JAE(LabelRef(name + "_end_done"))
				}

				// if input&3 == 0 {literals}
				ANDQ(U8(0x3), tag)
				JZ(LabelRef(name + "_lits"))
				// Fall through to copy
			}
		}
	}

	// Copy/Repeat
	// We populate length and offset before jumping to _copy_exec
	Label(name + "_copy")
	var copyIn reg.GPVirtual
	if preloadCopyVal && o.inputMargin > 4 {
		// Read 4 bytes after tag
		copyIn = GP32()
		MOVL(Mem{Base: src, Disp: 0}, copyIn)
	}
	CMPL(tag.As32(), U8(2))
	JB(LabelRef(name + "_copy_1"))
	JEQ(LabelRef(name + "_copy_2"))
	JMP(LabelRef(name + "_copy_3"))

	// TAG 1 - Copy 1
	PCALIGN(Imm(16))
	Label(name + "_copy_1")
	{
		if o.inputMargin < 2 {
			ADDQ(U8(2), src)
			testSrc(nil)
			MOVWQZX(Mem{Base: src, Disp: -2}, offset)
		} else {
			if preloadCopyVal {
				MOVWQZX(copyIn.As16(), offset)
			} else {
				MOVWQZX(Mem{Base: src, Disp: 0}, offset)
			}
			ADDQ(U8(2), src)
		}

		MOVQ(value, length)
		ANDL(U8(15), length.As32()) // length = length & 15
		SHRL(U8(6), offset.As32())  // offset = offset >> 6
		INCL(offset.As32())         // offset++
		if o.inputMargin >= 3 {
			// Branchless - slightly faster
			if preloadCopyVal {
				SHRL(U8(16), copyIn.As32())
			}
			tmp, src2 := GP64(), GP64()
			LEAQ(Mem{Base: src, Disp: 1}, src2)
			if preloadCopyVal {
				MOVBLZX(copyIn.As8(), tmp.As32())
			} else {
				MOVBLZX(Mem{Base: src, Disp: 0}, tmp.As32())
			}
			ADDL(U8(4), length.As32()) // length += 4
			LEAL(Mem{Base: tmp.As32(), Disp: 18}, tmp.As32())
			CMPL(length.As32(), U8(15+4))
			CMOVLEQ(tmp.As32(), length.As32())
			CMOVQEQ(src2, src)
			JMP(LabelRef(name + "_copy_exec"))
		} else {
			CMPL(length.As32(), U8(15))
			JNE(LabelRef(name + "_copy_1_short"))
			if o.inputMargin < 3 {
				ADDQ(U8(1), src)
				testSrc(nil)
				MOVBLZX(Mem{Base: src, Disp: -1}, length.As32())
			} else {
				if preloadCopyVal {
					MOVBLZX(copyIn.As8(), length.As32())
				} else {
					MOVBLZX(Mem{Base: src, Disp: 0}, length.As32())
				}
				LEAQ(Mem{Base: src, Disp: 1}, src)
			}
			LEAL(Mem{Base: length.As32(), Disp: 18}, length.As32())
			JMP(LabelRef(name + "_copy_exec"))

			Label(name + "_copy_1_short")
			LEAL(Mem{Base: length.As32(), Disp: 4}, length.As32()) // length += 4
			JMP(LabelRef(name + "_copy_exec_short"))
		}
	}

	// TAG 2 - Copy 2
	PCALIGN(Imm(16))
	Label(name + "_copy_2")
	{
		// length = int(src[s-3]) >> 2
		MOVQ(value.As64(), length.As64())
		//  offset = int(uint32(src[s-2]) | uint32(src[s-1])<<8)

		if preloadCopyVal {
			SHRL(U8(8), copyIn.As32())
		}
		CMPL(value.As32(), U8(61))
		JB(LabelRef(name + "_copy_2_0_extra")) // likely
		JEQ(LabelRef(name + "_copy_2_1_extra"))
		CMPL(length.As32(), U8(63))
		JB(LabelRef(name + "_copy_2_2_extra"))
		// 3 extra length bytes
		{
			if o.inputMargin < 3+3 {
				ADDQ(U8(6), src)
				testSrc(nil)
				MOVWQZX(Mem{Base: src, Disp: -5}, offset.As64())
				MOVL(Mem{Base: src, Disp: -4}, length.As32())
			} else {
				MOVWQZX(Mem{Base: src, Disp: 1}, offset.As64())
				MOVL(Mem{Base: src, Disp: 2}, length.As32())
				ADDQ(U8(6), src)
			}
			SHRL(U8(8), length.As32())
			LEAL(Mem{Base: length.As32(), Disp: 64}, length.As32())
			ADDQ(U8(64), offset)
			JMP(LabelRef(name + "_copy_exec_long_long"))
		}
		// 2 extra length bytes
		Label(name + "_copy_2_2_extra")
		{
			if o.inputMargin < 2+3 {
				ADDQ(U8(5), src)
				testSrc(nil)
				MOVWQZX(Mem{Base: src, Disp: -4}, offset.As64())
				MOVWLZX(Mem{Base: src, Disp: -2}, length.As32())
			} else {
				MOVWQZX(Mem{Base: src, Disp: 1}, offset.As64())
				MOVWLZX(Mem{Base: src, Disp: 3}, length.As32())
				ADDQ(U8(5), src)
			}
			LEAL(Mem{Base: length.As32(), Disp: 64}, length.As32())
			ADDQ(U8(64), offset)
			JMP(LabelRef(name + "_copy_exec_long_long"))
		}

		// 1 extra length bytes
		Label(name + "_copy_2_1_extra")
		{
			if o.inputMargin < 1+3 {
				ADDQ(U8(4), src)
				testSrc(nil)
				MOVWQZX(Mem{Base: src, Disp: -3}, offset.As64())
				MOVBLZX(Mem{Base: src, Disp: -1}, length.As32())
			} else {
				if preloadCopyVal {
					MOVL(copyIn.As32(), length.As32())
					SHRL(U8(16), length.As32())
					MOVWQZX(copyIn.As16(), offset.As64())
				} else {
					MOVWQZX(Mem{Base: src, Disp: 1}, offset.As64())
					MOVBLZX(Mem{Base: src, Disp: 3}, length.As32())
				}
				ADDQ(U8(4), src)
			}
			LEAL(Mem{Base: length.As32(), Disp: 64}, length.As32())
			ADDQ(U8(64), offset)
			JMP(LabelRef(name + "_copy_exec_long_long"))
		}
		Label(name + "_copy_2_0_extra")
		{
			if o.inputMargin < 0+3 {
				LEAQ(Mem{Base: src, Disp: 3}, src)
				testSrc(nil)
				MOVWQZX(Mem{Base: src, Disp: -2}, offset.As64())
			} else {
				if preloadCopyVal {
					MOVWQZX(copyIn.As16(), offset.As64())
				} else {
					MOVWQZX(Mem{Base: src, Disp: 1}, offset.As64())
				}
				LEAQ(Mem{Base: src, Disp: 3}, src)
			}
			LEAL(Mem{Base: length.As32(), Disp: 4}, length.As32())
			ADDQ(U8(64), offset)
			JMP(LabelRef(name + "_copy_short_no_ol"))
		}
	}
	// TAG 3 - Copy 2/3 fused
	PCALIGN(Imm(16))
	Label(name + "_copy_3")
	{
		if o.inputMargin < 4 {
			ADDQ(U8(4), src)
			testSrc(nil)
			MOVL(Mem{Base: src, Disp: -4}, offset.As32())
		} else {
			// Load offset for Copy3
			if preloadCopyVal {
				MOVL(copyIn.As32(), offset.As32())
			} else {
				MOVL(Mem{Base: src, Disp: 0}, offset.As32())
			}

			// Very hot?
			ADDQ(U8(4), src)
		}
		// same on Zen2, so just skip
		const trybmi = false
		lits := GP64()
		if trybmi {
			tmp := GP64()
			MOVL(U32(1|2<<8), tmp.As32())
			BEXTRL(tmp.As32(), value.As32(), lits.As32())
		} else {
			MOVQ(value.As64(), lits.As64())
			SHRQ(U8(1), lits.As64())
			ANDQ(U8(3), lits.As64())
		}

		BTL(U8(0), value.As32())
		JC(LabelRef(name + "_copy3_read"))
		// Copy 2 - fused
		{
			// length = 4 + int(val>>5)&7
			if trybmi {
				tmp := GP64()
				MOVL(U32(3|3<<8), tmp.As32())
				BEXTRL(tmp.As32(), value.As32(), value.As32())
			} else {
				SHRL(U8(3), value.As32()) // (value already shifted down 2)
				ANDL(U8(7), value.As32())
			}
			LEAL(Mem{Base: value, Disp: 4}, length.As32())
			if preloadCopyVal {
				SHRL(U8(8), copyIn.As32())
				MOVWQZX(copyIn.As16(), offset.As64())
			} else {
				// Just load offset instead of shifting.
				MOVWQZX(Mem{Base: src, Disp: -3}, offset.As64())
			}
			DECQ(src)
			INCQ(lits)
			// Add 1-3 lits before copy
			if o.inputMargin < 3+4 || o.outputMargin < 4 {
				testSrcDst(lits, 0)
				o.genMemMoveVeryShort(name+"_copy2_fused_lits", dst, src, lits, LabelRef(name+"_copy2_fused_lits_done"), 4)
			} else {
				tmp := GP64()
				MOVL(Mem{Base: src, Disp: 0}, tmp.As32())
				MOVL(tmp.As32(), Mem{Base: dst, Disp: 0})
			}
			Label(name + "_copy2_fused_lits_done")
			ADDQ(U8(64), offset.As64())
			ADDQ(lits, src)
			ADDQ(lits, dst)
			ADDQ(lits, dstPos)
			JMP(LabelRef(name + "_copy_short_no_ol"))
		}

		Label(name + "_copy3_read")
		{
			// offset is the newly loaded value..
			if trybmi {
				tmp := GP64()
				MOVL(U32(5|6<<8), tmp.As32())
				BEXTRL(tmp.As32(), offset.As32(), length.As32())
				MOVL(U32(11|16<<8), tmp.As32())
				BEXTRL(tmp.As32(), offset.As32(), offset.As32())
			} else {
				MOVL(offset.As32(), length.As32())
				SHRL(U8(5), length.As32())
				ANDL(U8(63), length.As32())
				SHRL(U8(11), offset.As32())
				ADDL(U32(65536), offset.As32())
			}

			CMPL(length.As32(), U8(61))
			JB(LabelRef(name + "_copy_3_0_extra")) // likely
			JEQ(LabelRef(name + "_copy_3_1_extra"))
			CMPL(length.As32(), U8(62))
			JEQ(LabelRef(name + "_copy_3_2_extra"))
			// 3 extra length bytes
			{
				if o.inputMargin < 4+3 {
					ADDQ(U8(3), src)
					testSrc(nil)
					MOVL(Mem{Base: src, Disp: -4}, length.As32())
				} else {
					MOVL(Mem{Base: src, Disp: -1}, length.As32())
					ADDQ(U8(3), src)
				}
				SHRL(U8(8), length.As32())
				LEAL(Mem{Base: length.As32(), Disp: 64}, length.As32())
				JMP(LabelRef(name + "_copy_fused_long"))
			}
			// 2 extra length bytes
			Label(name + "_copy_3_2_extra")
			{
				if o.inputMargin < 4+2 {
					ADDQ(U8(2), src)
					testSrc(nil)
					MOVWLZX(Mem{Base: src, Disp: -2}, length.As32())
				} else {
					MOVWLZX(Mem{Base: src, Disp: 0}, length.As32())
					ADDQ(U8(2), src)
				}
				LEAL(Mem{Base: length.As32(), Disp: 64}, length.As32())
				JMP(LabelRef(name + "_copy_fused_long"))
			}

			// 1 extra length bytes
			Label(name + "_copy_3_1_extra")
			{
				if o.inputMargin < 4+1 {
					ADDQ(U8(1), src)
					testSrc(nil)
					MOVBLZX(Mem{Base: src, Disp: -1}, length.As32())
				} else {
					MOVBLZX(Mem{Base: src, Disp: 0}, length.As32())
					ADDQ(U8(1), src)
				}
				LEAL(Mem{Base: length.As32(), Disp: 64}, length.As32())
				JMP(LabelRef(name + "_copy_fused_long"))
			}
			Label(name + "_copy_3_0_extra")
			{
				LEAL(Mem{Base: length.As32(), Disp: 4}, length.As32())
				if !alwaysLits {
					TESTL(lits.As32(), lits.As32())
					JZ(LabelRef(name + "_copy_short_no_ol"))
				}
				// Add 1-3 lits before copy
				if o.inputMargin < 3+4+4 || o.outputMargin < 4 {
					testSrcDst(lits, 0)
					o.genMemMoveVeryShort(name+"_copy3s_fused_lits", dst, src, lits, LabelRef(name+"_copy3s_fused_lits_done"), 4)
					Label(name + "_copy3s_fused_lits_done")
				} else {
					tmp := GP64()
					MOVL(Mem{Base: src, Disp: 0}, tmp.As32())
					MOVL(tmp.As32(), Mem{Base: dst, Disp: 0})
				}
				ADDQ(lits, src)
				ADDQ(lits, dst)
				ADDQ(lits, dstPos)
				JMP(LabelRef(name + "_copy_short_no_ol"))
			}
		}

		// Long Copy3 with maybe fused lits..
		Label(name + "_copy_fused_long")
		{
			// Branchless slightly faster.
			if !alwaysLits {
				TESTL(lits.As32(), lits.As32())
				JZ(LabelRef(name + "_copy_exec_long_long"))
			}

			// Add 1-3 lits before copy
			if o.inputMargin < 3+4+4 || o.outputMargin < 4 {
				testSrcDst(lits, 0)
				o.genMemMoveVeryShort(name+"_copy3_fused_lits", dst, src, lits, LabelRef(name+"_copy3_fused_lits_done"), 4)
				Label(name + "_copy3_fused_lits_done")
			} else {
				tmp := GP64()
				MOVL(Mem{Base: src, Disp: 0}, tmp.As32())
				MOVL(tmp.As32(), Mem{Base: dst, Disp: 0})
			}
			ADDQ(lits, src)
			ADDQ(lits, dst)
			ADDQ(lits, dstPos)
			JMP(LabelRef(name + "_copy_exec_long_long"))
		}
	}
	// Length always < 64
	copySrc := GP64()
	// checkOffset rejects copies that reach before the output: with a dictionary, before its content.
	// With the content in its own buffer, relocate does that, after copySrc is set.
	checkOffset := func() {
		if !reloc {
			CMPL(offset.As32(), dstPos.As32())
			JA(LabelRef("corrupt"))
		}
	}
	// relocate moves copySrc into the content for copies that reach before the block. Copies that reach
	// the end of the content take the slow path with t, the bytes in the content minus 1.
	var t reg.GPVirtual
	if reloc {
		t = GP64()
	}
	relocate := func() {
		if !reloc {
			return
		}
		tmp := GP64()
		MOVQ(copySrc, tmp)
		ADDQ(dd.contDelta, tmp)
		LEAQ(Mem{Base: offset, Disp: -1}, t)
		SUBQ(dstPos, t)
		CMOVQCC(tmp, copySrc)
		CMPQ(t, dd.contLen)
		JGE(LabelRef("corrupt"))
		CMPQ(t, length)
		JB(LabelRef(name + "_copy_cross"))
	}
	PCALIGN(Imm(16))
	Label(name + "_copy_exec_short")
	{
		checkOffset()
		testDstRel(length)
		if prefetch {
			Comment("Prefetch next tag")
			MOVBQZX(Mem{Base: src}, tag)
		}
		// Create source pointer with offset
		MOVQ(dst, copySrc)
		SUBQ(offset, copySrc)
		relocate()
		CMPL(offset.As32(), length.As32())
		JB(LabelRef(name + "_copy_overlap"))
		JMP(LabelRef(name + "_copy_short"))
	}
	o.outputMargin -= 4

	// 64 offset, 64 length
	PCALIGN(Imm(16))
	Label(name + "_copy_exec_long_long")
	{
		MOVQ(dst, copySrc)
		SUBQ(offset, copySrc)
		checkOffset()
		relocate()
		testDstRel(length)
		if prefetch {
			Comment("Prefetch next tag")
			MOVBQZX(Mem{Base: src}, tag)
		}
		o.genMemMoveLong64(name+"_copy_long_long", dst, copySrc, length, LabelRef(name+"_copy_done"))
	}

	// length 4 -> 64, no overlap
	// Very hot (16 byte copy mainly)
	PCALIGN(Imm(16))
	Label(name + "_copy_short_no_ol")
	{
		// Create source pointer with offset
		MOVQ(dst, copySrc)
		SUBQ(offset, copySrc)
		checkOffset()
		relocate()
		testDstRel(length)
		if prefetch {
			Comment("Prefetch next tag")
			MOVBQZX(Mem{Base: src}, tag)
		}
		o.genMemMoveShort(name+"_copy_short_no_ol", dst, copySrc, length, LabelRef(name+"_copy_done"), 4)
	}
	// Offset anything, length anything
	PCALIGN(Imm(16))
	Label(name + "_copy_exec")
	{
		checkOffset()
		testDstRel(length)
		// Create source pointer with offset
		MOVQ(dst, copySrc)
		SUBQ(offset, copySrc)
		relocate()
		if prefetch {
			Comment("Prefetch next tag")
			MOVBQZX(Mem{Base: src}, tag)
		}
		CMPL(offset.As32(), length.As32())
		JB(LabelRef(name + "_copy_overlap"))
		CMPL(length.As32(), U8(64))
		JAE(LabelRef(name + "_copy_long"))

		Label(name + "_copy_short")
		{
			o.genMemMoveShort(name+"_copy_short", dst, copySrc, length, LabelRef(name+"_copy_done"), 1)
		}
		Label(name + "_copy_long")
		{
			o.genMemMoveLong(name+"_copy_long", dst, copySrc, length, LabelRef(name+"_copy_done"))
		}
		o.outputMargin += 4
		Label(name + "_copy_done")
		{
			ADDQ(length, dst)
			ADDQ(length, dstPos)
			loopFinished()
		}
		Label(name + "_copy_overlap")
		{
			if o.inputMargin < 4 {
				if false {
					// Since overlaps are usually of shorter length,
					// This branch is not worth checking.
					// Use REP MOVSB for longer copies..
					CMPQ(length, U8(16))
					JAE(LabelRef(name + "_copy_overlap_repmovsb"))
					Label(name + "_copy_overlap_repmovsb")
					{
						MOVQ(copySrc, reg.RSI)
						MOVQ(dst, reg.RDI)
						MOVQ(length, reg.RCX)
						ADDQ(length, dstPos)
						Instruction(&ir.Instruction{Opcode: "REP"})
						Instruction(&ir.Instruction{Opcode: "MOVSB"})
						MOVQ(reg.RDI, dst)
						loopFinished()
					}
				}
				{
					tmp := GP64()
					ADDQ(length, dstPos)
					if !o.scalarMove {
						// Growing the completed prefix turns a long overlap into
						// non-overlapping copies. Each source span is already decoded.
						CMPQ(length, U8(128))
						JAE(LabelRef(name + "_copy_overlap_prefix"))
						CMPQ(offset, U8(16))
						JB(LabelRef(name + "_copy_overlap_simple"))
						CMPQ(length, U8(16))
						JB(LabelRef(name + "_copy_overlap_simple"))
						Label(name + "_copy_overlap_exact16")
						v := XMM()
						MOVOU(Mem{Base: copySrc}, v)
						MOVOU(v, Mem{Base: dst})
						ADDQ(U8(16), copySrc)
						ADDQ(U8(16), dst)
						SUBQ(U8(16), length)
						CMPQ(length, U8(16))
						JAE(LabelRef(name + "_copy_overlap_exact16"))
						TESTQ(length, length)
						JZ(LabelRef(name + "_copy_overlap_finished"))
					}
					Label(name + "_copy_overlap_simple")
					MOVB(Mem{Base: copySrc}, tmp.As8())
					MOVB(tmp.As8(), Mem{Base: dst})
					INCQ(copySrc)
					INCQ(dst)
					DECQ(length)
					JNZ(LabelRef(name + "_copy_overlap_simple"))
					if !o.scalarMove {
						Label(name + "_copy_overlap_finished")
					}
					loopFinished()
					if !o.scalarMove {
						Label(name + "_copy_overlap_prefix")
						prefix, chunk := GP64(), GP64()
						MOVQ(offset, prefix)
						Label(name + "_copy_overlap_prefix_loop")
						MOVQ(prefix, chunk)
						CMPQ(chunk, length)
						JBE(LabelRef(name + "_copy_overlap_prefix_size"))
						MOVQ(length, chunk)
						Label(name + "_copy_overlap_prefix_size")
						CMPQ(chunk, U8(64))
						JB(LabelRef(name + "_copy_overlap_prefix_short"))
						bounded := o
						bounded.inputMargin, bounded.outputMargin = 0, 0
						bounded.genMemMoveLong64(name+"_overlap_prefix", dst, copySrc, chunk,
							LabelRef(name+"_copy_overlap_prefix_done"))
						Label(name + "_copy_overlap_prefix_short")
						bounded.genMemMoveShort(name+"_overlap_prefix", dst, copySrc, chunk,
							LabelRef(name+"_copy_overlap_prefix_done"), 1)
						Label(name + "_copy_overlap_prefix_done")
						ADDQ(chunk, dst)
						SUBQ(chunk, length)
						JZ(LabelRef(name + "_copy_overlap_finished"))
						ADDQ(chunk, prefix)
						JMP(LabelRef(name + "_copy_overlap_prefix_loop"))
					}
				}

			} else {
				// Choose optimized one for offset 1,2,3 and have one for 4+ and 16+
				CMPL(offset.As32(), U8(16))
				JAE(LabelRef(name + "_copy_overlap_16"))
				CMPL(offset.As32(), U8(3))
				JA(LabelRef(name + "_copy_overlap_4"))
				JE(LabelRef(name + "_copy_overlap_3"))

				// < 3
				CMPL(offset.As32(), U8(2))
				JE(LabelRef(name + "_copy_overlap_2"))
				JMP(LabelRef(name + "_copy_overlap_1"))

				Label(name + "_copy_overlap_1")
				{
					tmp := GP64()
					MOVB(Mem{Base: copySrc}, tmp.As8())
					ADDQ(length.As64(), dstPos)
					Label(name + "_loop_overlap_1")
					MOVB(tmp.As8(), Mem{Base: dst})
					INCQ(dst)
					DECQ(length)
					JNZ(LabelRef(name + "_loop_overlap_1"))
					loopFinished()
				}

				Label(name + "_copy_overlap_2")
				{
					tmp := GP64()
					MOVW(Mem{Base: copySrc}, tmp.As16())
					ADDQ(length.As64(), dstPos)
					BTL(U8(0), length.As32())
					JNC(LabelRef(name + "_loop_overlap_2"))
					MOVB(tmp.As8(), Mem{Base: dst})
					// Load with 1 offset for loop
					MOVW(Mem{Base: copySrc, Disp: 1}, tmp.As16())
					INCQ(dst)
					DECQ(length)

					Label(name + "_loop_overlap_2")
					MOVW(tmp.As16(), Mem{Base: dst})
					ADDQ(U8(2), dst)
					SUBQ(U8(2), length)
					JNZ(LabelRef(name + "_loop_overlap_2"))
					loopFinished()
				}

				Label(name + "_copy_overlap_3")
				{
					tmp := GP64()
					MOVL(Mem{Base: copySrc}, tmp.As32())
					ADDQ(length.As64(), dstPos)
					SUBQ(U8(3), length) // length = length -3
					Label(name + "_loop_overlap_3")
					MOVL(tmp.As32(), Mem{Base: dst})
					ADDQ(U8(3), dst)
					SUBQ(U8(3), length)
					JA(LabelRef(name + "_loop_overlap_3"))

					// First word. We displace the read, otherwise we read before copySrc
					MOVW(Mem{Base: copySrc, Index: length, Scale: 1, Disp: 3}, tmp.As16())
					MOVW(tmp.As16(), Mem{Base: dst, Index: length, Scale: 1})
					// Last byte
					MOVB(Mem{Base: copySrc, Index: length, Disp: 2 + 3, Scale: 1}, tmp.As8())
					MOVB(tmp.As8(), Mem{Base: dst, Index: length, Disp: 2, Scale: 1})

					// Fix up dst
					LEAQ(Mem{Base: dst, Index: length, Disp: 3, Scale: 1}, dst)

					loopFinished()
				}
				// 4 or more...
				{
					Label(name + "_copy_overlap_4")
					ADDQ(length, dstPos)
					SUBQ(U8(4), length) // Length is length - 4
					Label(name + "_loop_overlap_4")
					tmp := GP64()
					MOVL(Mem{Base: copySrc}, tmp.As32())
					ADDQ(U8(4), copySrc)
					MOVL(tmp.As32(), Mem{Base: dst})
					ADDQ(U8(4), dst)
					SUBQ(U8(4), length)
					JA(LabelRef(name + "_loop_overlap_4"))
					// Fix up final longword...
					MOVL(Mem{Base: copySrc, Index: length, Scale: 1}, tmp.As32())
					MOVL(tmp.As32(), Mem{Base: dst, Index: length, Scale: 1})
					// Fix up dst
					LEAQ(Mem{Base: dst, Index: length, Disp: 4, Scale: 1}, dst)
					loopFinished()
				}
				// 16 or more...
				{
					Label(name + "_copy_overlap_16")
					ADDQ(length, dstPos)
					SUBQ(U8(16), length) // Length is length - 16
					Label(name + "_loop_overlap_16")
					tmp := XMM()
					MOVOU(Mem{Base: copySrc}, tmp)
					ADDQ(U8(16), copySrc)
					MOVOU(tmp, Mem{Base: dst})
					ADDQ(U8(16), dst)
					SUBQ(U8(16), length)
					JA(LabelRef(name + "_loop_overlap_16"))
					// Fix up final 16 bytes...
					MOVOU(Mem{Base: copySrc, Index: length, Scale: 1}, tmp)
					MOVOU(tmp, Mem{Base: dst, Index: length, Scale: 1})
					// Fix up dst
					LEAQ(Mem{Base: dst, Index: length, Disp: 16, Scale: 1}, dst)
					loopFinished()
				}

				if false {
					// Can be used as fallback for testing.
					Label(name + "_copy_overlap_simple")
					MOVQ(copySrc, reg.RSI)
					MOVQ(dst, reg.RDI)
					MOVQ(length, reg.RCX)
					ADDQ(length, dstPos)
					Instruction(&ir.Instruction{Opcode: "REP"})
					Instruction(&ir.Instruction{Opcode: "MOVSB"})
					MOVQ(reg.RDI, dst)
					loopFinished()
				}
			}
		}
	}

	if reloc {
		// A copy from the content that reaches its end: t+1 bytes from the content, then the rest from the
		// start of the block (SPEC_DICT.md 2.1). That output repeats with a period of offset, which divides the
		// block position from there on, so the rest copies in pieces of up to the block position, which don't overlap.
		Label(name + "_copy_cross")
		testDstRel(length)
		INCQ(t)
		SUBQ(t, length)
		MOVQ(length, dd.rest)
		MOVQ(t, length)
		Label(name + "_copy_cross_piece")
		CMPQ(length, U8(64))
		JA(LabelRef(name + "_copy_cross_long"))
		exact := o
		exact.inputMargin, exact.outputMargin = 0, 0
		exact.genMemMoveShort(name+"_copy_cross", dst, copySrc, length, LabelRef(name+"_copy_cross_next"), 1)
		Label(name + "_copy_cross_long")
		o.genMemMoveLong(name+"_copy_cross", dst, copySrc, length, LabelRef(name+"_copy_cross_next"))
		Label(name + "_copy_cross_next")
		ADDQ(length, dst)
		ADDQ(length, dstPos)
		MOVQ(dd.rest, length)
		TESTQ(length, length)
		JZ(LabelRef(name + "_copy_cross_done"))
		MOVQ(dst, copySrc)
		SUBQ(dstPos, copySrc)
		CMPQ(length, dstPos)
		JBE(LabelRef(name + "_copy_cross_last"))
		MOVQ(dstPos, length)
		Label(name + "_copy_cross_last")
		SUBQ(length, dd.rest)
		JMP(LabelRef(name + "_copy_cross_piece"))
		Label(name + "_copy_cross_done")
		if prefetch {
			MOVBQZX(Mem{Base: src}, tag)
		}
		loopFinished()
	}

	// DONE - store if last was literal if needed.
	Label(name + "_end_copy")
	Label(name + "_end_done")
}

// q returns the 64-bit form of a general-purpose register. The frame locals
// are 8 bytes and accessed with 64-bit operations so the arm64 lowering can
// keep them in registers; every value stored in them is a zero-extended
// 32-bit position or offset, so the 64-bit forms compute the same results.
func q(r reg.Register) reg.Register { return r.(reg.GP).As64() }
