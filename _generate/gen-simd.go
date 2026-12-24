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
	. "github.com/honeycombio/avo/build"
	"github.com/honeycombio/avo/gotypes"
	. "github.com/honeycombio/avo/operand"
	"github.com/honeycombio/avo/reg"
)

const (
	// simdMaxLen is the longest literal or match length without an escape.
	simdMaxLen = 32
	// simdBatch is how many operations the AVX-512 loops expand at a time.
	simdBatch = 64
)

// genSIMD generates the operation loops of SIMD blocks (SPEC_SIMD.md).
func genSIMD() {
	tab := simdPatternTable()
	otab := NewDataAddr(Symbol{Name: "·simdOffTab"}, 0)
	genSIMDExec("simdExecAVX2", false, false, false, simdEscBranch, tab, otab)
	genSIMDExec("simdExecDeltaAVX2", true, false, false, simdEscBranch, tab, otab)
	genSIMDStats()
	ptab := simdPermTable()
	// VPSHUFB indexes of the low byte of each dword.
	lowb := GLOBL("simdLowByteTab", RODATA|NOPTR)
	DATA(0, U64(0x0404040400000000))
	DATA(8, U64(0x0c0c0c0c08080808))
	// The lane numbers of dwords.
	iota := GLOBL("simdIotaTab", RODATA|NOPTR)
	for i := 0; i < 16; i += 2 {
		DATA(4*i, U64(uint64(i+1)<<32|uint64(i)))
	}
	genSIMDExec512("simdExecAVX512", false, false, false, simdEscBranch, ptab, lowb, iota, otab)
	genSIMDExec512("simdExecDeltaAVX512", true, false, false, simdEscBranch, ptab, lowb, iota, otab)
	genSIMDStats512()
	// Last, so the other functions keep their layout.
	genSIMDExec("simdExecFlatAVX2", false, true, false, simdEscBranch, tab, otab)
	genSIMDExec("simdExecFlatDeltaAVX2", true, true, false, simdEscBranch, tab, otab)
	genSIMDExec512("simdExecFlatAVX512", false, true, false, simdEscBranch, ptab, lowb, iota, otab)
	genSIMDExec512("simdExecFlatDeltaAVX512", true, true, false, simdEscBranch, ptab, lowb, iota, otab)
	for _, k := range []struct {
		name        string
		delta, flat bool
	}{{"simdExec", false, false}, {"simdExecDelta", true, false}, {"simdExecFlat", false, true}, {"simdExecFlatDelta", true, true}} {
		genSIMDExec512(k.name+"AVX512Esc", k.delta, k.flat, false, simdEscWide, ptab, lowb, iota, otab)
		genSIMDExec(k.name+"AVX2NoEsc", k.delta, k.flat, false, simdEscNone, tab, otab)
		genSIMDExec512(k.name+"AVX512NoEsc", k.delta, k.flat, false, simdEscNone, ptab, lowb, iota, otab)
	}
	// Blocks with a dictionary (SPEC_DICT.md 2): chunks with entries, and blocks whose content stays in place.
	// The AVX-512 loops are for chunks with entries only.
	simdEntTab = GLOBL("simdEntTab", RODATA|NOPTR)
	for i, b := range []byte{136, 34, 0x3f} {
		for j := 0; j < 64; j += 8 {
			DATA(64*i+j, U64(uint64(b)*0x0101010101010101))
		}
	}
	for _, k := range []struct {
		name        string
		delta, flat bool
	}{{"", false, false}, {"Delta", true, false}, {"Flat", false, true}, {"FlatDelta", true, true}} {
		genSIMDExecEnt("simdExecEnt"+k.name+"AVX2", k.delta, k.flat, false, tab, otab)
		genSIMDExecEnt("simdExecReloc"+k.name+"AVX2", k.delta, k.flat, true, tab, otab)
		genSIMDExec512("simdExecEnt"+k.name+"AVX512", k.delta, k.flat, false, simdEscEnt, ptab, lowb, iota, otab)
	}
	genSIMDEntStats()
	genSIMDRun(tab, ptab, lowb, iota, otab)
}

// genSIMDEntStats generates the token checks of chunks of blocks of type 4 (SPEC_DICT.md 2.4), for multiples
// of 32 bytes with AVX2, and for any length above 0 with AVX-512. See simdEntStats.
func genSIMDEntStats() {
	const doc = "the sum of the match length codes, how many tokens have the literal bit (counted 2 times) and the repeat bit, " +
		"how many have code 33 and entry codes, and the sum of the entry codes. ok is false for tokens above 199, " +
		"and for entry tokens with bit 0 set."
	// 32 bytes each of 0x3f, 2, 1, 33, 136 and 199. The AVX2 loop has too few registers to keep them.
	ctab := GLOBL("simdEntStatsTab", RODATA|NOPTR)
	for i, b := range []byte{0x3f, 2, 1, 33, 136, 199} {
		for j := 0; j < 32; j += 8 {
			DATA(32*i+j, U64(uint64(b)*0x0101010101010101))
		}
	}
	c := func(i int) Mem { return ctab.Offset(32 * i) }
	names := []string{"codes", "lit", "rep", "esc", "ent", "entc"}
	const sig = "func(b *byte, n int) (codes, lit, rep, esc, ent, entc int, ok bool)"

	TEXT("simdEntStatsAVX2", NOSPLIT, sig)
	Doc("simdEntStatsAVX2 returns the statistics of n tokens, a multiple of 32, of a block of type 4:", doc, "")
	Pragma("noescape")
	p, end, zero, valid := simdStatsStart()
	acc := simdZeros(6)
	Label("simdEntStatsAVX2_loop")
	{
		t, x, e, y := YMM(), YMM(), YMM(), YMM()
		VMOVDQU(Mem{Base: p}, t)
		VPMINUB(c(5), t, x)
		VPCMPEQB(t, x, x)
		VPAND(x, valid, valid)
		// Entries are the tokens from 136 on.
		VPMAXUB(c(4), t, e)
		VPCMPEQB(t, e, e)
		VPAND(c(2), t, x)
		VPAND(e, x, y)
		VPCMPEQB(zero, y, y)
		VPAND(y, valid, valid)
		simdSum(x, zero, acc[2])
		VPAND(c(1), t, x)
		simdSum(x, zero, acc[1])
		VPAND(c(2), e, x)
		simdSum(x, zero, acc[4])
		VPSRLW(U8(2), t, x)
		VPAND(c(0), x, x)
		VPAND(x, e, y)
		simdSum(y, zero, acc[5])
		VPCMPEQB(c(3), x, y)
		VPAND(c(2), y, y)
		simdSum(y, zero, acc[3])
		simdSum(x, zero, acc[0])
	}
	simdStatsNext(p, end, "simdEntStatsAVX2_loop")
	simdStatsEnd(valid, names, acc...)

	TEXT("simdEntStatsAVX512", NOSPLIT, sig)
	Doc("simdEntStatsAVX512 returns the statistics of n tokens, n > 0, of a block of type 4:", doc, "")
	Pragma("noescape")
	p, rem, zero, bad := simdStats512Start()
	acc = simdZeros512(4)
	codes, lit, rep, entc := acc[0], acc[1], acc[2], acc[3]
	esc, ent := GP64(), GP64()
	XORQ(esc, esc)
	XORQ(ent, ent)
	m3f, m2, m1 := simdConst(0x3f3f3f3f), simdConst(0x02020202), simdConst(0x01010101)
	c33, c136, c199 := simdConst(0x21212121), simdConst(0x88888888), simdConst(0xc7c7c7c7)
	Label("simdEntStatsAVX512_loop")
	{
		t, _ := simdStats512Load(p, rem)
		k, ke, x, y := K(), K(), ZMM(), ZMM()
		VPCMPUB(U8(6), c199, t, k)
		KORQ(k, bad, bad)
		VPCMPUB(U8(5), c136, t, ke)
		VPTESTMB(m1, t, ke, k)
		KORQ(k, bad, bad)
		simdCount(ke, ent)
		VPSRLW(U8(2), t, x)
		VPANDD(m3f, x, x)
		VPCMPEQB(c33, x, k)
		simdCount(k, esc)
		VMOVDQU8_Z(x, ke, y)
		simdSum(y, zero, entc)
		simdSum(x, zero, codes)
		VPANDD(m2, t, x)
		simdSum(x, zero, lit)
		VPANDD(m1, t, x)
		simdSum(x, zero, rep)
	}
	simdStats512Next(p, rem, "simdEntStatsAVX512_loop")
	Store(esc, Return("esc"))
	Store(ent, Return("ent"))
	simdStats512End(bad, nil, []string{"codes", "lit", "rep", "entc"}, codes, lit, rep, entc)
}

// simdEntTab holds 64 bytes each of 136, the first token of entries, 34, the first entry code, and the mask 0x3f.
var simdEntTab Mem

// simdEsc selects how an exec loop handles escaped lengths.
type simdEsc int

const (
	// simdEscBranch branches out of the loop for each escape.
	simdEscBranch simdEsc = iota
	// simdEscNone is for chunks without escapes: the loop has no escape checks.
	simdEscNone
	// simdEscWide (AVX-512) is for chunks with many escapes, see genSIMDExec512 and simdManyEsc.
	simdEscWide
	// simdEscEnt (AVX-512) is simdEscWide for chunks with entries, see genSIMDExec512.
	simdEscEnt
)

// simdPermTable returns 33 rows of 32 VPERMB indexes, indexed by min(offset, 32).
// Byte i of row r is i % r, and i in row 32. Row 0 is row 1, see simdPatternTable.
func simdPermTable() Mem {
	tab := GLOBL("simdPermTab", RODATA|NOPTR)
	for r := 0; r <= simdMaxLen; r++ {
		for j := 0; j < 32; j += 8 {
			var v uint64
			for k := 7; k >= 0; k-- {
				v = v<<8 | uint64((j+k)%max(r, 1))
			}
			DATA(r*32+j, U64(v))
		}
	}
	return tab
}

// simdPatternTable returns 33 rows of 32 bytes, indexed by min(offset, 32).
// Byte i of row r is 0x80 (keep the plain loaded byte) when i < r or r >= 32,
// otherwise i % r, which indexes the first 16 source bytes broadcast to both lanes.
// Row 0 is row 1: a delta reference at position 0 repeats dst[0], which is 0.
func simdPatternTable() Mem {
	tab := GLOBL("simdPatternTab", RODATA|NOPTR)
	for r := 0; r <= simdMaxLen; r++ {
		var row [32]byte
		p := max(r, 1)
		for i := range row {
			row[i] = 0x80
			if p < simdMaxLen && i >= p {
				row[i] = byte(i % p)
			}
		}
		for j := 0; j < 32; j += 8 {
			var v uint64
			for k := 7; k >= 0; k-- {
				v = v<<8 | uint64(row[j+k])
			}
			DATA(r*32+j, U64(v))
		}
	}
	return tab
}

// simdOffset loads the next offset symbol and its raw bits: o = base + bits.
// The symbol and bits are only consumed for new offsets. t is the token; nrep is 1 for a new offset.
func simdOffset(t reg.GPVirtual, ocp, raw reg.Register, pos reg.GPVirtual, otab Mem) (o, nrep reg.GPVirtual) {
	o = GP64()
	MOVBQZX(Mem{Base: ocp}, o)
	ot := GP64()
	LEAQ(otab, ot)
	MOVL(Mem{Base: ot, Index: o, Scale: 4}, o.As32())
	nrep = GP64()
	MOVQ(t, nrep)
	ANDQ(U8(1), nrep)
	XORQ(U8(1), nrep)
	ADDQ(nrep, ocp)
	v, c := GP64(), GP64()
	MOVQ(pos, v)
	SHRQ(U8(3), v)
	MOVQ(Mem{Base: raw, Index: v, Scale: 1}, v)
	MOVQ(pos, c)
	ANDQ(U8(7), c)
	SHRXQ(c, v, v)
	MOVL(o.As32(), c.As32())
	SHRL(U8(24), c.As32())
	BZHIQ(c, v, v)
	ANDL(U32(0xffffff), o.As32())
	ADDQ(v, o)
	NEGQ(nrep)
	ANDQ(nrep, c)
	ADDQ(c, pos)
	return o, nrep
}

// genSIMDExec generates a loop that runs the first n operations of a chunk, see simdExecGo.
// With delta, the first 32 literals of each operation are added to their delta references.
// With flat, the chunk has the no-overlap flag, see simdExecFlatGo, and its offset bits start at bit pos.
// esc selects how escaped lengths are handled.
// With run, the loop takes the chunk itself, and checks that it fits, see simdRunStart.
func genSIMDExec(name string, delta, flat, run bool, esc simdEsc, tab, otab Mem) {
	switch {
	case run:
		TEXT(name, NOSPLIT, "func(dst, lits []byte, c *simdChunk, k0 int, st *[4]int) int")
		Doc(name+" runs the operations of c from k0 on, and returns where it stopped, or -1 if they do not fit.",
			"st holds the output position, the literal position, the repeat offset and an error flag.", "")
	case flat:
		TEXT(name, NOSPLIT, "func(dst, lits, tok, ll, offc, raw, esc *byte, n, pos int, st *[4]int)")
		Doc(name+" runs the first n operations of a chunk with the no-overlap flag, from bit pos of raw.",
			"Their operations must start at position 32 or later. st holds the output position,",
			"the literal position, the repeat offset and an error flag.", "")
	default:
		TEXT(name, NOSPLIT, "func(dst, lits, tok, ll, offc, raw, esc *byte, n int, st *[4]int)")
		Doc(name+" runs the first n operations of a chunk. st holds the output position,",
			"the literal position, the repeat offset and an error flag.", "")
	}
	Pragma("noescape")
	dst, litp, tok, llp, ocp, raw, end := GP64(), GP64(), GP64(), GP64(), GP64(), GP64(), GP64()
	stp := GP64()
	d, last, pos := GP64(), GP64(), GP64()
	escp, litsArg := Param("esc"), Param("lits")
	if run {
		// avo then gives them the registers that they have in the other loops, whose proof covers this code too.
		d, last = last, d
		escp, litsArg = ReturnIndex(0), Param("lits").Base()
		simdRunStart(name, flat, esc, otab, dst, litp, tok, llp, ocp, raw, end, d, last, pos)
		Label(name + "_start")
	} else {
		Load(Param("dst"), dst)
		Load(Param("lits"), litp)
		Load(Param("tok"), tok)
		Load(Param("ll"), llp)
		Load(Param("offc"), ocp)
		Load(Param("raw"), raw)
		Load(Param("n"), end)
		ADDQ(tok, end)
		Load(Param("st"), stp)
		MOVQ(Mem{Base: stp}, d)
		ADDQ(Mem{Base: stp, Disp: 8}, litp)
		MOVQ(Mem{Base: stp, Disp: 16}, last)
		if flat {
			Load(Param("pos"), pos)
		} else {
			XORQ(pos, pos)
		}
	}
	CMPQ(tok, end)
	JAE(LabelRef(name + "_done"))

	// 64 also aligns the function to 64, so the loop's place in cache lines is the same in every build.
	PCALIGN(Imm(64))
	Label(name + "_loop")
	t := GP64()
	MOVBQZX(Mem{Base: tok}, t)
	lv := YMM()
	VMOVDQU(Mem{Base: litp}, lv)
	var dr, rs reg.GPVirtual
	var rv reg.VecVirtual
	if delta {
		// The references use the repeat offset from before this operation, clamped to the position.
		dr, rs, rv = GP64(), GP64(), YMM()
		MOVQ(last, dr)
		if flat {
			// Raised to 32 first. The position is at least 32, so the references don't repeat.
			c := GP64()
			MOVL(U32(simdMaxLen), c.As32())
			CMPQ(dr, c)
			CMOVQCS(c, dr)
		}
		CMPQ(dr, d)
		CMOVQHI(d, dr)
		MOVQ(d, rs)
		SUBQ(dr, rs)
		if !flat {
			CMPQ(dr, U8(simdMaxLen))
			JB(LabelRef(name + "_dpattern"))
		}
		VMOVDQU(Mem{Base: dst, Index: rs, Scale: 1}, rv)
		if !flat {
			Label(name + "_dadd")
		}
		VPADDB(rv, lv, lv)
	}
	VMOVDQU(lv, Mem{Base: dst, Index: d, Scale: 1})
	llv, f := GP64(), GP64()
	MOVBQZX(Mem{Base: llp}, llv)
	MOVQ(t, f)
	SHRQ(U8(1), f)
	ANDQ(U8(1), f)
	ADDQ(f, llp)
	NEGQ(f)
	ANDQ(f, llv)
	if esc == simdEscBranch {
		CMPQ(llv, U8(simdMaxLen+1))
		JE(LabelRef(name + "_litlong"))
		Label(name + "_litback")
	}
	ADDQ(llv, d)
	ADDQ(llv, litp)

	o, nrep := simdOffset(t, ocp, raw, pos, otab)
	TESTQ(nrep, nrep)
	CMOVQNE(o, last)
	// Matches copy from the repeat offset clamped to the position.
	r := GP64()
	MOVQ(last, r)
	if flat {
		SHRQ(U8(2), t)
		CMPQ(r, t)
		JB(LabelRef(name + "_raise"))
		Label(name + "_raised")
	}
	// Offsets beyond the position clamp to it, in a branch out of the loop: valid, but our encoders never emit them.
	CMPQ(r, d)
	JA(LabelRef(name + "_clamp"))
	Label(name + "_clamped")
	src := GP64()
	MOVQ(d, src)
	SUBQ(r, src)
	srcMem := Mem{Base: dst, Index: src, Scale: 1}
	dstMem := Mem{Base: dst, Index: d, Scale: 1}
	if !flat {
		SHRQ(U8(2), t)
		CMPQ(r, t)
		JB(LabelRef(name + "_pattern"))
	}
	mv := YMM()
	VMOVDQU(srcMem, mv)
	VMOVDQU(mv, dstMem)
	Label(name + "_check")
	if esc == simdEscBranch {
		CMPQ(t, U8(simdMaxLen+1))
		JE(LabelRef(name + "_long"))
	}
	Label(name + "_next")
	ADDQ(t, d)
	INCQ(tok)
	CMPQ(tok, end)
	JB(LabelRef(name + "_loop"))

	Label(name + "_done")
	VZEROUPPER()
	stp = Load(Param("st"), GP64()).(reg.GPVirtual)
	MOVQ(d, Mem{Base: stp})
	lits := Load(litsArg, GP64())
	SUBQ(lits, litp)
	MOVQ(litp, Mem{Base: stp, Disp: 8})
	MOVQ(last, Mem{Base: stp, Disp: 16})
	if run {
		c := Load(Param("c"), GP64())
		SUBQ(Mem{Base: c, Disp: scTok}, tok)
		Store(tok, ReturnIndex(0))
	}
	RET()

	pattern := func(row reg.GPVirtual, m Mem, out reg.VecVirtual) {
		tp := GP64()
		LEAQ(tab, tp)
		SHLQ(U8(5), row)
		bv, tv := YMM(), YMM()
		VMOVDQU(m, out)
		VBROADCASTI128(m, bv)
		VMOVDQU(Mem{Base: tp, Index: row, Scale: 1}, tv)
		VPSHUFB(tv, bv, bv)
		VPBLENDVB(tv, out, bv, out)
	}
	if !flat {
		// Taken when the clamped offset is below min(ml, 33). Row 32 is a plain copy.
		simdOutOfLine(name + "_pattern")
		pv := YMM()
		pattern(r, srcMem, pv)
		VMOVDQU(pv, dstMem)
		JMP(LabelRef(name + "_check"))
	}

	if delta && !flat {
		simdOutOfLine(name + "_dpattern")
		pattern(dr, Mem{Base: dst, Index: rs, Scale: 1}, rv)
		JMP(LabelRef(name + "_dadd"))
	}

	if flat {
		simdRaise(name, r, t)
	}
	simdOutOfLine(name + "_clamp")
	MOVQ(d, r)
	JMP(LabelRef(name + "_clamped"))
	if esc == simdEscBranch {
		simdEscapes(name, func(a, b Op) { VMOVDQU(a, b) }, dst, litp, d, llv, src, t, !flat, escp)
	}
}

// simdRaise generates the raise of the offset r of a match with length code t, which is above r, to name_raised.
// Valid blocks never take it. Escaped matches (code 33) only raise r to 32.
func simdRaise(name string, r, t reg.Register) {
	simdOutOfLine(name + "_raise")
	CMPQ(t, U8(simdMaxLen+1))
	JNE(LabelRef(name + "_raiseml"))
	CMPQ(r, U8(simdMaxLen))
	JAE(LabelRef(name + "_raised"))
	MOVQ(U32(simdMaxLen), r)
	JMP(LabelRef(name + "_raised"))
	Label(name + "_raiseml")
	MOVQ(t, r)
	JMP(LabelRef(name + "_raised"))
}

// simdEscapes generates the paths of escaped literal and match lengths of an operation loop.
// Escaped literal lengths are 33 plus an escape byte, and the first 32 literals are stored.
// The escape cursor lives in escp, an argument or result slot: only escapes touch it, and the registers are taken.
// mov moves 32 bytes. check sets the error flag for escaped matches at offsets below 32.
func simdEscapes(name string, mov func(src, dst Op), dst, litp, d, llv, src, t reg.Register, check bool, escp gotypes.Component) {
	simdOutOfLine(name + "_litlong")
	{
		ep := Load(escp, GP64())
		cnt := GP64()
		MOVBQZX(Mem{Base: ep}, cnt)
		INCQ(ep)
		Store(ep, escp)
		LEAQ(Mem{Base: cnt, Disp: simdMaxLen + 1}, llv)
		simdLongRest(name+"_litloop", name+"_litback", mov, litp, dst, d, cnt, true)
	}

	simdOutOfLine(name + "_long")
	{
		if check {
			// Matches longer than 32 bytes need an offset of at least 32.
			dist := GP64()
			MOVQ(d, dist)
			SUBQ(src, dist)
			CMPQ(dist, U8(simdMaxLen))
			JAE(LabelRef(name + "_longok"))
			sp := Load(Param("st"), GP64())
			MOVQ(U32(1), Mem{Base: sp, Disp: 24})
			Label(name + "_longok")
		}
		ep := Load(escp, GP64())
		cnt := GP64()
		MOVBQZX(Mem{Base: ep}, cnt)
		INCQ(ep)
		Store(ep, escp)
		LEAQ(Mem{Base: cnt, Disp: simdMaxLen + 1}, t)
		simdLongRest(name+"_longloop", name+"_next", mov, src, dst, d, cnt, false)
	}
}

// simdLongRest copies the bytes of an escaped literal run (from base) or match (from dst+base) after the first 32,
// to dst+d+32, and jumps to back. esc is the escape byte: the length less 33. Lengths up to 96 take no loop, as the
// number of passes of one is hard to predict; longer ones go on in steps of 64 bytes. It copies in order, 32 bytes
// at a time, for offsets from 32, and writes up to 63 bytes past the end.
func simdLongRest(loop, back string, mov func(src, dst Op), base, dst, d, esc reg.Register, lits bool) {
	s, o := GP64(), GP64()
	LEAQ(Mem{Base: base, Disp: 32}, s)
	LEAQ(Mem{Base: d, Disp: 32}, o)
	copy64 := func() {
		for disp := 0; disp < 64; disp += 32 {
			src := Mem{Base: dst, Index: s, Scale: 1, Disp: disp}
			if lits {
				src = Mem{Base: s, Disp: disp}
			}
			y := YMM()
			mov(src, y)
			mov(y, Mem{Base: dst, Index: o, Scale: 1, Disp: disp})
		}
	}
	next := func() {
		ADDQ(U8(64), s)
		ADDQ(U8(64), o)
	}
	copy64()
	SUBQ(U8(63), esc)
	JBE(LabelRef(back))
	next()
	Label(loop)
	copy64()
	next()
	SUBQ(U8(64), esc)
	JA(LabelRef(loop))
	JMP(LabelRef(back))
}

// simdEntSig is the signature of the loops for blocks with a dictionary, see genSIMDExecEnt.
const simdEntSig = "func(dst, lits, tok, ll, offc, raw, esc *byte, n, pos int, st *[4]int, book *byte, dir *[65536]uint32, end int, cont *byte, cl int) int"

// simdParam returns the address of parameter name.
func simdParam(name string) Mem { return simdAddr(Param(name)) }

// simdAddr returns the address of a parameter or result, or of a part of one.
func simdAddr(c gotypes.Component) Mem {
	p, err := c.Resolve()
	if err != nil {
		panic(err)
	}
	return p.Addr
}

// simdSetError sets the error flag of the loop state.
func simdSetError() {
	sp := Load(Param("st"), GP64())
	MOVQ(U32(1), Mem{Base: sp, Disp: 24})
}

// genSIMDExecEnt generates a loop that runs operations of chunks of blocks with a dictionary, see simdExecEnt:
// chunks with entries of the phrase book, and with reloc any chunk of a block whose content stays in place.
// Positions count from the start of the content: with reloc, dst is the output, which starts at position cl,
// and the content of cl bytes at cont needs 64 readable bytes after it. Copies that reach the content read it there,
// those that also need bytes of the output gather them in a buffer or byte by byte, out of the loop.
// Entry operations branch out of the loop and copy 64 bytes from book.
// The loop runs up to n operations from bit pos of raw, and returns how many it ran: it stops before an operation
// that could write at position end or later. Its copies of escaped lengths end exactly.
func genSIMDExecEnt(name string, delta, flat, reloc bool, tab, otab Mem) {
	TEXT(name, NOSPLIT, simdEntSig)
	what := "a chunk with entries"
	if reloc {
		what = "a chunk of a block whose content stays in place"
	}
	Doc(name+" runs up to n operations of "+what+", from bit pos of raw, and returns how many it ran.",
		"st holds the output position, the literal position, the repeat offset and an error flag.", "")
	Pragma("noescape")
	var buf Mem
	if reloc {
		buf = AllocLocal(64)
	}
	// The parameters end, cont and cl hold what the loop reads of them.
	limM, deltaM, clm1M := simdParam("end"), simdParam("cont"), simdParam("cl")
	dst := Load(Param("dst"), GP64())
	{
		// An operation writes 32 literals, and up to 64 bytes after up to 32 literals.
		e := Load(Param("end"), GP64())
		SUBQ(U8(96), e)
		MOVQ(e, limM)
	}
	if reloc {
		// dst becomes position 0, as if the content were in front of the output, and the content is at dst+delta.
		c, l := GP64(), GP64()
		Load(Param("cl"), l)
		SUBQ(l, dst)
		DECQ(l)
		MOVQ(l, clm1M)
		Load(Param("cont"), c)
		SUBQ(dst, c)
		MOVQ(c, deltaM)
	}
	litp := Load(Param("lits"), GP64())
	tok := Load(Param("tok"), GP64())
	llp := Load(Param("ll"), GP64())
	ocp := Load(Param("offc"), GP64())
	raw := Load(Param("raw"), GP64())
	end := Load(Param("n"), GP64())
	ADDQ(tok, end)
	stp := Load(Param("st"), GP64())
	d, last := GP64(), GP64()
	MOVQ(Mem{Base: stp}, d)
	ADDQ(Mem{Base: stp, Disp: 8}, litp)
	MOVQ(Mem{Base: stp, Disp: 16}, last)
	pos := GP64()
	Load(Param("pos"), pos)
	CMPQ(tok, end)
	JAE(LabelRef(name + "_done"))

	// relocate makes src read the content when it is before the output, and sets x to the bytes of the content
	// left from src, minus 1, if it is. Otherwise x is negative.
	relocate := func(src, x reg.GPVirtual) {
		tmp := GP64()
		MOVQ(src, tmp)
		ADDQ(deltaM, tmp)
		MOVQ(clm1M, x)
		SUBQ(src, x)
		CMOVQCC(tmp, src)
	}
	// pattern loads the 32 bytes of a match or references at offset row below 32 from m, as simdPatternTable does.
	pattern := func(row reg.GPVirtual, m Mem, out reg.VecVirtual) {
		tp, ro := GP64(), GP64()
		LEAQ(tab, tp)
		MOVQ(row, ro)
		SHLQ(U8(5), ro)
		bv, tv := YMM(), YMM()
		VMOVDQU(m, out)
		VBROADCASTI128(m, bv)
		VMOVDQU(Mem{Base: tp, Index: ro, Scale: 1}, tv)
		VPSHUFB(tv, bv, bv)
		VPBLENDVB(tv, out, bv, out)
	}
	// gather stores in buf the 32 bytes from src, which reads the content with x+1 bytes of it left,
	// and from buf+x+1 the output from its start. src and x are overwritten.
	gather := func(src, x reg.GPVirtual) {
		y := YMM()
		VMOVDQU(Mem{Base: dst, Index: src, Scale: 1}, y)
		VMOVDQU(y, buf)
		MOVQ(clm1M, src)
		VMOVDQU(Mem{Base: dst, Index: src, Scale: 1, Disp: 1}, y)
		LEAQ(buf, src)
		VMOVDQU(y, Mem{Base: src, Index: x, Scale: 1, Disp: 1})
	}

	// 64 also aligns the function to 64, so the loop's place in cache lines is the same in every build.
	PCALIGN(Imm(64))
	Label(name + "_loop")
	CMPQ(d, limM)
	JG(LabelRef(name + "_done"))
	t := GP64()
	MOVBQZX(Mem{Base: tok}, t)
	lv := YMM()
	VMOVDQU(Mem{Base: litp}, lv)
	var dr, rs, dx reg.GPVirtual
	var rv reg.VecVirtual
	if delta {
		// The references use the repeat offset from before this operation, clamped to the position.
		dr, rs, rv = GP64(), GP64(), YMM()
		MOVQ(last, dr)
		if flat {
			// Raised to 32 first. The position is at least 32, so the references don't repeat.
			c := GP64()
			MOVL(U32(simdMaxLen), c.As32())
			CMPQ(dr, c)
			CMOVQCS(c, dr)
		}
		CMPQ(dr, d)
		CMOVQHI(d, dr)
		MOVQ(d, rs)
		SUBQ(dr, rs)
		if reloc {
			// Up to 31 bytes of the content left: the references continue into the output.
			dx = GP64()
			relocate(rs, dx)
			CMPQ(dx, U8(simdMaxLen-1))
			JB(LabelRef(name + "_dcross"))
		}
		if !flat {
			CMPQ(dr, U8(simdMaxLen))
			JB(LabelRef(name + "_dpattern"))
		}
		VMOVDQU(Mem{Base: dst, Index: rs, Scale: 1}, rv)
		Label(name + "_dadd")
		VPADDB(rv, lv, lv)
	}
	VMOVDQU(lv, Mem{Base: dst, Index: d, Scale: 1})
	llv, f := GP64(), GP64()
	MOVBQZX(Mem{Base: llp}, llv)
	MOVQ(t, f)
	SHRQ(U8(1), f)
	ANDQ(U8(1), f)
	ADDQ(f, llp)
	NEGQ(f)
	ANDQ(f, llv)
	CMPQ(llv, U8(simdMaxLen+1))
	JE(LabelRef(name + "_litlong"))
	Label(name + "_litback")
	ADDQ(llv, d)
	ADDQ(llv, litp)
	// Tokens 136 and up copy entries.
	CMPQ(t, U32(136))
	JAE(LabelRef(name + "_entry"))
	o, nrep := simdOffset(t, ocp, raw, pos, otab)
	TESTQ(nrep, nrep)
	CMOVQNE(o, last)
	// Matches copy from the repeat offset clamped to the position.
	r := GP64()
	MOVQ(last, r)
	if flat {
		SHRQ(U8(2), t)
		CMPQ(r, t)
		JB(LabelRef(name + "_raise"))
		Label(name + "_raised")
	}
	CMPQ(r, d)
	JA(LabelRef(name + "_clamp"))
	Label(name + "_clamped")
	src := GP64()
	MOVQ(d, src)
	SUBQ(r, src)
	if !flat {
		SHRQ(U8(2), t)
	}
	var x reg.GPVirtual
	if reloc {
		// A match that needs more bytes than the content has left from its start continues into the output.
		x = GP64()
		relocate(src, x)
		CMPQ(x, t)
		JB(LabelRef(name + "_cross"))
	}
	srcMem := Mem{Base: dst, Index: src, Scale: 1}
	dstMem := Mem{Base: dst, Index: d, Scale: 1}
	if !flat {
		// The offset is below the length only for matches in the output: in the content, x is below the offset.
		CMPQ(r, t)
		JB(LabelRef(name + "_pattern"))
	}
	mv := YMM()
	VMOVDQU(srcMem, mv)
	VMOVDQU(mv, dstMem)
	Label(name + "_check")
	CMPQ(t, U8(simdMaxLen+1))
	JE(LabelRef(name + "_long"))
	Label(name + "_next")
	ADDQ(t, d)
	Label(name + "_next2")
	INCQ(tok)
	CMPQ(tok, end)
	JB(LabelRef(name + "_loop"))

	Label(name + "_done")
	VZEROUPPER()
	stp = Load(Param("st"), GP64())
	MOVQ(d, Mem{Base: stp})
	lits := Load(Param("lits"), GP64())
	SUBQ(lits, litp)
	MOVQ(litp, Mem{Base: stp, Disp: 8})
	MOVQ(last, Mem{Base: stp, Disp: 16})
	t0 := Load(Param("tok"), GP64())
	SUBQ(t0, tok)
	Store(tok, ReturnIndex(0))
	RET()

	if !flat {
		// Taken when the clamped offset is below min(ml, 33). Row 32 is a plain copy.
		simdOutOfLine(name + "_pattern")
		pv := YMM()
		pattern(r, srcMem, pv)
		VMOVDQU(pv, dstMem)
		JMP(LabelRef(name + "_check"))
	}
	if delta && !flat {
		simdOutOfLine(name + "_dpattern")
		pattern(dr, Mem{Base: dst, Index: rs, Scale: 1}, rv)
		JMP(LabelRef(name + "_dadd"))
	}
	if delta && reloc {
		// References with fewer than 32 bytes of the content left continue into the output.
		simdOutOfLine(name + "_dcross")
		gather(rs, dx)
		if !flat {
			CMPQ(dr, U8(simdMaxLen))
			JB(LabelRef(name + "_dcrosspattern"))
		}
		VMOVDQU(buf, rv)
		JMP(LabelRef(name + "_dadd"))
		if !flat {
			Label(name + "_dcrosspattern")
			pattern(dr, buf, rv)
			JMP(LabelRef(name + "_dadd"))
		}
	}
	if reloc {
		simdOutOfLine(name + "_cross")
		CMPQ(t, U8(simdMaxLen+1))
		JE(LabelRef(name + "_long"))
		gather(src, x)
		y := YMM()
		CMPQ(r, t)
		JB(LabelRef(name + "_crosspattern"))
		VMOVDQU(buf, y)
		VMOVDQU(y, dstMem)
		JMP(LabelRef(name + "_next"))
		Label(name + "_crosspattern")
		pattern(r, buf, y)
		VMOVDQU(y, dstMem)
		JMP(LabelRef(name + "_next"))
	}
	if flat {
		simdRaise(name, r, t)
	}
	simdOutOfLine(name + "_clamp")
	MOVQ(d, r)
	JMP(LabelRef(name + "_clamped"))

	simdOutOfLine(name + "_entry")
	{
		// The entry number is 2^n-1 plus n raw bits, with n = code - 34.
		SHRQ(U8(2), t)
		SUBQ(U8(34), t)
		v, c, e := GP64(), GP64(), GP64()
		MOVQ(pos, v)
		SHRQ(U8(3), v)
		MOVQ(Mem{Base: raw, Index: v, Scale: 1}, v)
		MOVQ(pos, c)
		ANDQ(U8(7), c)
		SHRXQ(c, v, v)
		BZHIQ(t, v, v)
		ADDQ(t, pos)
		MOVL(U32(1), c.As32())
		SHLXQ(t, c, c)
		DECQ(c)
		ADDQ(v, c)
		Load(Param("dir"), v)
		MOVL(Mem{Base: v, Index: c, Scale: 4}, e.As32())
		Load(Param("book"), v)
		MOVL(e.As32(), c.As32())
		ANDL(U32(1<<24-1), c.As32())
		ADDQ(c, v)
		y := YMM()
		VMOVDQU(Mem{Base: v}, y)
		VMOVDQU(y, dstMem)
		VMOVDQU(Mem{Base: v, Disp: 32}, y)
		VMOVDQU(y, Mem{Base: dst, Index: d, Scale: 1, Disp: 32})
		SHRL(U8(24), e.As32())
		ADDQ(e, d)
		JMP(LabelRef(name + "_next2"))
	}

	simdOutOfLine(name + "_litlong")
	{
		ep := Load(Param("esc"), GP64())
		cnt, lx := GP64(), GP64()
		MOVBQZX(Mem{Base: ep}, cnt)
		// The literals and 64 bytes after them must stay before end, which limM holds minus 96. If they don't,
		// the operation runs again from its start in Go, which finds its stream positions from the operations run.
		LEAQ(Mem{Base: d, Index: cnt, Scale: 1, Disp: 1}, lx)
		CMPQ(lx, limM)
		JG(LabelRef(name + "_done"))
		INCQ(ep)
		Store(ep, Param("esc"))
		LEAQ(Mem{Base: cnt, Disp: simdMaxLen + 1}, llv)
		// 32-byte steps after the first: (ll-32+31)>>5 = (escape+32)>>5.
		ADDQ(U8(simdMaxLen), cnt)
		SHRQ(U8(5), cnt)
		s, so := GP64(), GP64()
		LEAQ(Mem{Base: litp, Disp: 32}, s)
		LEAQ(Mem{Base: d, Disp: 32}, so)
		Label(name + "_litloop")
		y := YMM()
		VMOVDQU(Mem{Base: s}, y)
		VMOVDQU(y, Mem{Base: dst, Index: so, Scale: 1})
		ADDQ(U8(32), s)
		ADDQ(U8(32), so)
		DECQ(cnt)
		JNZ(LabelRef(name + "_litloop"))
		JMP(LabelRef(name + "_litback"))
	}

	simdOutOfLine(name + "_long")
	{
		// Matches longer than 32 bytes need an offset of at least 32.
		CMPQ(r, U8(simdMaxLen))
		JAE(LabelRef(name + "_longok"))
		simdSetError()
		Label(name + "_longok")
		var lx reg.GPVirtual
		if reloc {
			// The bytes of the content left from the start of the match, minus 1, or negative.
			lx = GP64()
			MOVQ(clm1M, lx)
			SUBQ(d, lx)
			ADDQ(r, lx)
		}
		ep := Load(Param("esc"), GP64())
		cnt := GP64()
		MOVBQZX(Mem{Base: ep}, cnt)
		INCQ(ep)
		Store(ep, Param("esc"))
		LEAQ(Mem{Base: cnt, Disp: simdMaxLen + 1}, t)
		LEAQ(Mem{Base: d, Index: t, Scale: 1, Disp: -96}, cnt)
		CMPQ(cnt, limM)
		JG(LabelRef(name + "_past"))
		if reloc {
			CMPQ(lx, t)
			JB(LabelRef(name + "_crossbytes"))
		}
		// 32-byte steps after the first 32 bytes, then the last 32 bytes, which the offset of at least 32 makes valid.
		MOVQ(t, cnt)
		SUBQ(U8(simdMaxLen+1), cnt)
		SHRQ(U8(5), cnt)
		s, so := GP64(), GP64()
		LEAQ(Mem{Base: src, Disp: 32}, s)
		LEAQ(Mem{Base: d, Disp: 32}, so)
		JZ(LabelRef(name + "_longlast"))
		Label(name + "_longloop")
		y := YMM()
		VMOVDQU(Mem{Base: dst, Index: s, Scale: 1}, y)
		VMOVDQU(y, Mem{Base: dst, Index: so, Scale: 1})
		ADDQ(U8(32), s)
		ADDQ(U8(32), so)
		DECQ(cnt)
		JNZ(LabelRef(name + "_longloop"))
		Label(name + "_longlast")
		LEAQ(Mem{Base: src, Index: t, Scale: 1, Disp: -32}, s)
		LEAQ(Mem{Base: d, Index: t, Scale: 1, Disp: -32}, so)
		VMOVDQU(Mem{Base: dst, Index: s, Scale: 1}, y)
		VMOVDQU(y, Mem{Base: dst, Index: so, Scale: 1})
		JMP(LabelRef(name + "_next"))

		if reloc {
			// Byte by byte: the bytes left in the content, then the output from its start.
			simdOutOfLine(name + "_crossbytes")
			op, b := GP64(), GP64()
			LEAQ(Mem{Base: dst, Index: d, Scale: 1}, op)
			ADDQ(op, t)
			ADDQ(dst, src)
			INCQ(lx)
			Label(name + "_crossb1")
			MOVBLZX(Mem{Base: src}, b.As32())
			MOVB(b.As8(), Mem{Base: op})
			INCQ(src)
			INCQ(op)
			DECQ(lx)
			JNZ(LabelRef(name + "_crossb1"))
			MOVQ(clm1M, src)
			LEAQ(Mem{Base: dst, Index: src, Scale: 1, Disp: 1}, src)
			Label(name + "_crossb2")
			CMPQ(op, t)
			JAE(LabelRef(name + "_crossb3"))
			MOVBLZX(Mem{Base: src}, b.As32())
			MOVB(b.As8(), Mem{Base: op})
			INCQ(src)
			INCQ(op)
			JMP(LabelRef(name + "_crossb2"))
			Label(name + "_crossb3")
			MOVQ(t, d)
			SUBQ(dst, d)
			JMP(LabelRef(name + "_next2"))
		}
	}
	// A match past end: the block is corrupt.
	simdOutOfLine(name + "_past")
	simdSetError()
	JMP(LabelRef(name + "_done"))
}

// simdLongOffsetCheck sets the error flag when o is below 32: matches longer than 32 bytes need an offset of at least 32.
func simdLongOffsetCheck(name string, o reg.Register) {
	CMPQ(o, U8(simdMaxLen))
	JAE(LabelRef(name + "_longok"))
	sp := Load(Param("st"), GP64())
	MOVQ(U32(1), Mem{Base: sp, Disp: 24})
	Label(name + "_longok")
}

// simdResolve512 stores the literal and match lengths of a batch as words in llx and mlx, from its literal
// lengths l (0 without literals) and tokens tb. Escaped lengths (33) add the next escape byte,
// and an operation's literal length escape comes before its match escape.
func simdResolve512(l, tb reg.VecVirtual, llx, mlx Mem, escp gotypes.Component) {
	kl, km := K(), K()
	VPCMPEQB(simdConst(0x21212121), l, kl)
	// Length code 33 is tokens 132 and up.
	VPCMPUB(U8(5), simdConst(0x84848484), tb, km)
	a, b, msk, x := GP64(), GP64(), GP64(), GP64()
	KMOVQ(kl, a)
	KMOVQ(km, b)
	ep := Load(escp, GP64())
	cff := simdConst(0x00ff00ff)
	// Up to 128 escapes: 32 operations at a time, two escape lanes each.
	for h := range 2 {
		// Bit 2i is the literal escape of operation 32h+i, bit 2i+1 its match escape.
		k := GP64()
		MOVQ(U64(0x5555555555555555), msk)
		PDEPQ(msk, a, k)
		SHLQ(U8(1), msk)
		PDEPQ(msk, b, x)
		ORQ(x, k)
		if h == 0 {
			SHRQ(U8(32), a)
			SHRQ(U8(32), b)
		}
		ke := K()
		KMOVQ(k, ke)
		e := ZMM()
		VPEXPANDB_Z(Mem{Base: ep}, ke, e)
		POPCNTQ(k, k)
		ADDQ(k, ep)
		var ly, ty reg.Register = l.AsY(), tb.AsY()
		if h == 1 {
			ly, ty = YMM(), YMM()
			VEXTRACTI64X4(U8(1), l, ly)
			VEXTRACTI64X4(U8(1), tb, ty)
		}
		w, y := ZMM(), ZMM()
		VPMOVZXBW(ly, w)
		VPANDD(cff, e, y)
		VPADDW(y, w, w)
		VMOVDQU64(w, Mem{Base: llx.Base, Disp: llx.Disp + 64*h})
		VPMOVZXBW(ty, w)
		VPSRLW(U8(2), w, w)
		VPSRLW(U8(8), e, y)
		VPADDW(y, w, w)
		VMOVDQU64(w, Mem{Base: mlx.Base, Disp: mlx.Disp + 64*h})
	}
	Store(ep, escp)
}

// simdConst returns a vector with every dword set to c.
func simdConst(c uint32) reg.VecVirtual {
	r, z := GP32(), ZMM()
	MOVL(U32(c), r)
	VPBROADCASTD(r, z)
	return z
}

// genSIMDExec512 generates a loop that runs the first n operations of a chunk, see simdExecGo.
// Each batch of simdBatch operations is first expanded with AVX-512 into the literal length and
// the resolved offset of each operation, so the copy loop does no stream bookkeeping.
// The moves are EVEX encoded, as the constants can push the copy registers above Y15.
// With flat, the chunk has the no-overlap flag, see simdExecFlatGo, and its offset bits start at bit pos.
// With simdEscWide, for chunks with many escapes (simdManyEsc), the expansion also resolves the escaped lengths,
// and the loop copies 64 literals and 64 match bytes at once, so only lengths above 64 branch.
// simdEscEnt is simdEscWide for chunks with entries of the phrase book of a block of type 4, see genSIMDExecEnt:
// the expansion also looks up the entries, which the copy loop selects without a branch.
// With run, the loop takes a chunk and checks that its operations fit, see simdRunStart.
func genSIMDExec512(name string, delta, flat, run bool, esc simdEsc, tab, lowbTab, iotaTab, otab Mem) {
	ent := esc == simdEscEnt
	wide := esc == simdEscWide || ent
	switch {
	case run:
		TEXT(name, NOSPLIT, "func(dst, lits []byte, c *simdChunk, k0 int, st *[4]int) int")
		Doc(name+" runs the operations of c from k0 on, and returns where it stopped, or -1 if they do not fit.",
			"st holds the output position, the literal position, the repeat offset and an error flag.", "")
	case ent:
		// The frame is over the nosplit limit.
		TEXT(name, 0, "func(dst, lits, tok, ll, offc, raw *byte, nraw int, esc *byte, n, pos int, st *[4]int, book *byte, dir *[65536]uint32, end int) int")
		Doc(name+" runs up to n operations of a chunk with entries, from bit pos of raw, and returns how many it ran.",
			"st holds the output position, the literal position, the repeat offset and an error flag.",
			"nraw is the readable size of raw.", "")
	case flat:
		TEXT(name, NOSPLIT, "func(dst, lits, tok, ll, offc, raw *byte, nraw int, esc *byte, n, pos int, st *[4]int)")
		Doc(name+" runs the first n operations of a chunk with the no-overlap flag, from bit pos of raw.",
			"Their operations must start at position 32 or later. st holds the output position,",
			"the literal position, the repeat offset and an error flag. nraw is the readable size of raw.", "")
	default:
		TEXT(name, NOSPLIT, "func(dst, lits, tok, ll, offc, raw *byte, nraw int, esc *byte, n int, st *[4]int)")
		Doc(name+" runs the first n operations of a chunk. st holds the output position,",
			"the literal position, the repeat offset and an error flag. nraw is the readable size of raw.", "")
	}
	Pragma("noescape")
	// The literal lengths of the batch, and with wide its match lengths, as words.
	llx, offx := AllocLocal(simdBatch), AllocLocal(4*simdBatch)
	var mlx Mem
	if wide {
		llx, mlx = AllocLocal(2*simdBatch), AllocLocal(2*simdBatch)
	}
	// With ent, the descriptors of the entries of the batch, 0 for other operations, their numbers,
	// and the tokens without the entries. sEsc holds the escapes of the batch, and sLast the offset in effect before it.
	var entx, entn, tokx, sEsc, sLast Mem
	if ent {
		entx, entn, tokx = AllocLocal(4*simdBatch), AllocLocal(4*simdBatch), AllocLocal(simdBatch)
		sEsc, sLast = AllocLocal(8), AllocLocal(8)
	}
	var sEnd, sPos Mem
	if !run {
		sEnd, sPos = AllocLocal(8), AllocLocal(8)
	}
	at := func(m Mem, i reg.Register, scale uint8) Mem {
		m.Index, m.Scale = i, scale
		return m
	}

	// The next literal and token, literal length, offset symbol and escape, and the raw bits with
	// their readable size. A loop that takes a chunk has those that are not in its arguments on the stack.
	var dstM, litM, tokM, llM, offcM, rawM, nrawM Mem
	if !run {
		llM, offcM, rawM, nrawM = simdParam("ll"), simdParam("offc"), simdParam("raw"), simdParam("nraw")
	}
	escp, litsArg := Param("esc"), Param("lits")
	// Where the check leaves the output position and the repeat offset.
	var start []reg.GPVirtual
	if run {
		escp, litsArg = ReturnIndex(0), Param("lits").Base()
		// The check has registers of its own, so that it is the same code as in the loops with AVX2, and what follows it
		// the same as in the other loops with AVX-512. One proof then covers both.
		dst, litp, tok, llp, ocp, raw, end := GP64(), GP64(), GP64(), GP64(), GP64(), GP64(), GP64()
		GP64()
		last, d, pos := GP64(), GP64(), GP64()
		if !flat {
			// In place of the slots that the check has with flat.
			AllocLocal(32)
		}
		simdRunStart(name, flat, esc, otab, dst, litp, tok, llp, ocp, raw, end, d, last, pos)
		sEnd, sPos = AllocLocal(8), AllocLocal(8)
		tokM, llM, offcM, rawM, nrawM = AllocLocal(8), AllocLocal(8), AllocLocal(8), AllocLocal(8), AllocLocal(8)
		dstM, litM = AllocLocal(8), AllocLocal(8)
		Label(name + "_start")
		// The copy loop runs at least one operation.
		CMPQ(tok, end)
		JAE(LabelRef(name + "_none"))
		for _, v := range []struct {
			r reg.GPVirtual
			m Mem
		}{{dst, dstM}, {litp, litM}, {tok, tokM}, {llp, llM}, {ocp, offcM}, {raw, rawM}, {end, sEnd}, {pos, sPos}} {
			MOVQ(v.r, v.m)
		}
		start = []reg.GPVirtual{d, last}
	}
	e, dst, litp, tok, stp, d := GP64(), GP64(), GP64(), GP64(), GP64(), GP64()
	if run {
		// In the order of the other loops, so that avo picks the same registers. That it does the same in the check
		// takes a use of dst after it, so dst has a slot too.
		Load(Param("c"), e)
		MOVQ(dstM, dst)
		MOVQ(litM, litp)
		MOVQ(tokM, tok)
		Load(Param("st"), stp)
		MOVQ(start[0], d)
	} else {
		// The copy loop runs at least one operation.
		Load(Param("n"), e)
		TESTQ(e, e)
		if ent {
			JZ(LabelRef(name + "_none"))
		} else {
			JZ(LabelRef(name + "_ret"))
		}
		Load(Param("dst"), dst)
		Load(Param("lits"), litp)
		Load(Param("tok"), tok)
		Load(Param("st"), stp)
		MOVQ(Mem{Base: stp}, d)
		ADDQ(Mem{Base: stp, Disp: 8}, litp)
	}
	// The offset in effect after the last expanded operation, in every lane.
	carry := ZMM()
	VPBROADCASTD(Mem{Base: stp, Disp: 16}, carry)
	// The repeat offset before each operation. Only delta references need it: without, the offset after
	// the operations run comes from the expansion.
	var last reg.GPVirtual
	if delta {
		last = GP64()
		if run {
			MOVQ(start[1], last)
		} else {
			MOVQ(Mem{Base: stp, Disp: 16}, last)
		}
	}
	if run {
		MOVQ(Mem{Base: e, Disp: scRaw + 8}, e)
		MOVQ(e, nrawM)
	}
	// With ent, the parameter end holds the last position an operation starts from: it writes 64 literals and
	// 64 bytes after up to 64 literals. book holds its distance from dst, so entries read book+offset from dst.
	var limM, bookM Mem
	if ent {
		limM, bookM = simdParam("end"), simdParam("book")
		x := Load(Param("end"), GP64())
		SUBQ(U32(128), x)
		MOVQ(x, limM)
		Load(Param("book"), x)
		SUBQ(dst, x)
		MOVQ(x, bookM)
	}
	if !run {
		ADDQ(tok, e)
		MOVQ(e, sEnd)
		p := GP64()
		if flat || ent {
			Load(Param("pos"), p)
		} else {
			XORQ(p, p)
		}
		MOVQ(p, sPos)
	}
	zero := ZMM()
	VPXORD(zero, zero, zero)
	ones := ZMM()
	VPTERNLOGD(U8(0xff), ones, ones, ones)
	c1, c2, c1f := simdConst(0x01010101), simdConst(0x02020202), simdConst(0x1f1f1f1f)
	c7, c8, c15 := simdConst(7), simdConst(8), simdConst(15)
	iota := ZMM()
	VMOVDQU32(iotaTab, iota)
	// Dword lanes 0-7 select qword 0, lanes 8-15 qword 1.
	gidx := ZMM()
	{
		r, k := GP32(), K()
		MOVL(U32(0xff00), r)
		KMOVW(r, k)
		VMOVDQA32_Z(c2, k, gidx)
	}
	c0123 := simdConst(0x03020100)
	// Selects the low byte of each dword into all its bytes.
	lowb := ZMM()
	VBROADCASTI32X4(lowbTab, lowb)

	// Without delta, the expansion raises the offsets, from the tokens of the batch.
	// With ent, the copy loop does, as it keeps the repeat offset of each operation.
	raise := flat && !delta && !ent
	var tokv, c32 reg.VecVirtual
	if raise {
		tokv, c32 = ZMM(), simdConst(simdMaxLen)
	}

	// The lanes of the batch's operations with literals and with new offsets, and with ent those with entries.
	kLit, kNew := K(), K()
	var kEnt reg.OpmaskVirtual
	if ent {
		kEnt = K()
	}
	// The offset symbols of the batch with 0 for repeats, their raw bit counts, the bit counts
	// before each within its 8 operations, and the bit position of each 8 operations.
	sym, nb8, exc8, qabs := ZMM(), ZMM(), ZMM(), ZMM()
	// The largest offset of the batch, and of the one in effect before it, in each lane.
	omax := ZMM()

	// group decodes the offsets of operations 16h to 16h+15 of the batch into o.
	// Symbol 0 decodes as offset 0, which then takes the offset before it.
	group := func(h int, o Mem) {
		// The lane each operation takes its offset from: the last new offset up to it, or -1 for the carry.
		from := ZMM()
		{
			kg := kNew
			if h > 0 {
				kg = K()
				KSHIFTRQ(U8(16*h), kNew, kg)
			}
			VMOVDQA64(ones, from)
			VMOVDQA32(iota, kg, from)
			for i := 1; i < 16; i *= 2 {
				x := ZMM()
				VALIGND(U8(16-i), ones, from, x)
				VPMAXSD(x, from, from)
			}
		}
		s, nb, bp := ZMM(), ZMM(), ZMM()
		qs := qabs
		if h == 0 {
			VPMOVZXBD(sym.AsX(), s)
			VPMOVZXBD(nb8.AsX(), nb)
			VPMOVZXBD(exc8.AsX(), bp)
		} else {
			for _, v := range [][2]reg.VecVirtual{{sym, s}, {nb8, nb}, {exc8, bp}} {
				x := XMM()
				VEXTRACTI32X4(U8(h), v[0], x)
				VPMOVZXBD(x, v[1])
			}
			qs = ZMM()
			VALIGNQ(U8(2*h), qabs, qabs, qs)
		}
		{
			x := ZMM()
			VPERMD(qs, gidx, x)
			VPADDD(x, bp, bp)
		}
		// The 64 raw bytes from the byte holding the first bit position.
		w := ZMM()
		{
			r, wb := GP64(), GP64()
			VMOVQ(qs.AsX(), wb)
			SHRQ(U8(3), wb)
			MOVQ(nrawM, r)
			SUBQ(wb, r)
			// BZHI only reads the low byte of the length.
			c := GP64()
			MOVL(U32(64), c.As32())
			CMPQ(r, c)
			CMOVQGT(c, r)
			MOVQ(I32(-1), c)
			BZHIQ(r, c, c)
			kr := K()
			KMOVQ(c, kr)
			MOVQ(rawM, c)
			VMOVDQU8_Z(at(Mem{Base: c}, wb, 1), kr, w)
			x := ZMM()
			SHLQ(U8(3), wb)
			VPBROADCASTD(wb.As32(), x)
			VPSUBD(x, bp, x)
			// Gather the 4 bytes from each bit position, then shift and mask.
			VPSRLD(U8(3), x, x)
			VPSHUFB(lowb, x, x)
			VPADDB(c0123, x, x)
			VPERMB(w, x, w)
		}
		VPANDD(c7, bp, bp)
		VPSRLVD(bp, w, w)
		hi := ZMM()
		VPSLLVD(nb, ones, hi)
		VPANDND(w, hi, w)
		// The offset is (s&7 | min(s, 8)&8) << nb, plus the bits.
		base := ZMM()
		VPMINUD(c8, s, base)
		VPTERNLOGD(U8(0xd8), c7, s, base)
		VPSLLVD(nb, base, base)
		var ke reg.OpmaskVirtual
		if ent {
			// The number of an entry is 2^nb-1 plus the bits: the bits that hi doesn't have.
			ke = kEnt
			if h > 0 {
				ke = K()
				KSHIFTRQ(U8(16*h), kEnt, ke)
			}
			VPANDND(ones, hi, ke, base)
		}
		VPADDD(w, base, w)
		VPERMI2D(carry, w, from)
		VPMAXUD(from, omax, omax)
		if ent {
			// The numbers, and descriptor 0 for every operation: the entries get theirs after the expansion.
			VMOVDQU32(w, Mem{Base: entn.Base, Disp: entn.Disp + 64*h})
			VMOVDQU32(zero, Mem{Base: entx.Base, Disp: entx.Disp + 64*h})
		}
		if raise {
			// The copy loop uses the offsets raised to min(ml, 32); the carry stays the repeat offset.
			x, ml := XMM(), ZMM()
			if h == 0 {
				VPMOVZXBD(tokv.AsX(), ml)
			} else {
				VEXTRACTI32X4(U8(h), tokv, x)
				VPMOVZXBD(x, ml)
			}
			VPSRLD(U8(2), ml, ml)
			VPMINUD(c32, ml, ml)
			VPMAXUD(from, ml, ml)
			VMOVDQU32(ml, o)
		} else {
			VMOVDQU32(from, o)
		}
		VPERMD(from, c15, carry)
	}

	Label(name + "_batch")
	VMOVDQA64(carry, omax)
	if ent && !delta {
		VMOVD(carry.AsX(), sLast)
	}
	m := GP64()
	{
		c := GP64()
		MOVQ(sEnd, m)
		SUBQ(tok, m)
		MOVL(U32(simdBatch), c.As32())
		CMPQ(m, c)
		CMOVQGT(c, m)
	}
	// The tokens of the batch.
	tb := tokv
	if !raise {
		tb = ZMM()
	}
	// With ent, the tokens without the entries, whose match length codes the loops then see as 0.
	tm := tb
	{
		r := GP64()
		MOVQ(I32(-1), r)
		BZHIQ(m, r, r)
		kv := K()
		KMOVQ(r, kv)
		VMOVDQU8_Z(Mem{Base: tok}, kv, tb)
		VPTESTMB(c2, tb, kLit)
		VPTESTNMB(c1, tb, kv, kNew)
		if ent {
			// Tokens 136 and up copy entries, which have no offset symbol.
			VPCMPUB(U8(5), simdEntTab, tb, kv, kEnt)
			KANDNQ(kNew, kEnt, kNew)
			kn := K()
			KNOTQ(kEnt, kn)
			tm = ZMM()
			VMOVDQU8_Z(tb, kn, tm)
			VMOVDQU64(tm, tokx)
		}
	}
	// expand places the next values of the stream, from the address in next, at the lanes in k.
	// The memory form only reads the values it places, so it stays inside the stream.
	expand := func(k reg.OpmaskVirtual, next Mem, v reg.VecVirtual) {
		n := GP64()
		KMOVQ(k, n)
		POPCNTQ(n, n)
		p := GP64()
		MOVQ(next, p)
		VPEXPANDB_Z(Mem{Base: p}, k, v)
		ADDQ(n, p)
		MOVQ(p, next)
	}
	{
		l := ZMM()
		expand(kLit, llM, l)
		if wide {
			if ent {
				r := Load(Param("esc"), GP64())
				MOVQ(r, sEsc)
			}
			simdResolve512(l, tm, llx, mlx, escp)
			if ent {
				r := Load(Param("esc"), GP64())
				SUBQ(sEsc, r)
				MOVQ(r, sEsc)
			}
		} else {
			VMOVDQU64(l, llx)
		}
		expand(kNew, offcM, sym)
	}
	{
		// nb = max(s>>3 - 1, 0). Its sums within 8 operations fit in bytes.
		x, y := ZMM(), ZMM()
		VPSRLW(U8(3), sym, x)
		VPANDD(c1f, x, x)
		VPSUBUSB(c1, x, nb8)
		if ent {
			// Entry numbers have code-34 raw bits.
			VPSRLW(U8(2), tb, x)
			VPANDD(simdEntTab.Offset(128), x, x)
			VPSUBB(simdEntTab.Offset(64), x, x)
			VMOVDQU8(x, kEnt, nb8)
		}
		VMOVDQA64(nb8, x)
		for _, sh := range []uint8{8, 16, 32} {
			VPSLLQ(U8(sh), x, y)
			VPADDB(y, x, x)
		}
		VPSUBB(nb8, x, exc8)
		t, q := ZMM(), ZMM()
		VPSADBW(zero, nb8, t)
		VMOVDQA64(t, q)
		for i := 1; i < 8; i *= 2 {
			VALIGNQ(U8(8-i), zero, q, y)
			VPADDQ(y, q, q)
		}
		VPSUBQ(t, q, qabs)
		VPBROADCASTQ(sPos, y)
		VPADDQ(y, qabs, qabs)
		r := GP64()
		VALIGNQ(U8(7), q, q, y)
		VMOVQ(y.AsX(), r)
		ADDQ(r, sPos)
	}
	for h := range simdBatch / 16 {
		if h > 0 {
			CMPQ(m, U8(16*h))
			JBE(LabelRef(name + "_exec"))
		}
		group(h, Mem{Base: offx.Base, Disp: offx.Disp + 64*h})
	}
	Label(name + "_exec")
	if ent {
		// The descriptors of the entries, from the directory. A gather of 16 lanes costs more than loading
		// them one at a time, and looking them up in the copy loop delays the copies of all operations.
		msk, i, x, dirp := GP64(), GP64(), GP64(), GP64()
		KMOVQ(kEnt, msk)
		TESTQ(msk, msk)
		JZ(LabelRef(name + "_desc"))
		Load(Param("dir"), dirp)
		Label(name + "_descloop")
		BSFQ(msk, i)
		MOVL(at(entn, i, 4), x.As32())
		MOVL(Mem{Base: dirp, Index: x, Scale: 4}, x.As32())
		MOVL(x.As32(), at(entx, i, 4))
		LEAQ(Mem{Base: msk, Disp: -1}, x)
		ANDQ(x, msk)
		JNZ(LabelRef(name + "_descloop"))
		Label(name + "_desc")
	}
	// Positions only grow, so when neither the offsets of the batch nor the one in effect before it are
	// beyond the position at its start, no operation of the batch clamps, and it runs without the checks.
	// Valid encoders never need the clamp, so outside the start of a block this is the common case.
	{
		y, x, x2 := YMM(), XMM(), XMM()
		VEXTRACTI64X4(U8(1), omax, y)
		VPMAXUD(y, omax.AsY(), y)
		VEXTRACTI128(U8(1), y, x)
		VPMAXUD(x, y.AsX(), x)
		VPSHUFD(U8(0x4e), x, x2)
		VPMAXUD(x2, x, x)
		VPSHUFD(U8(0xb1), x, x2)
		VPMAXUD(x2, x, x)
		r := GP32()
		VMOVD(x, r)
		CMPQ(r.As64(), d)
		JA(LabelRef(name + "_execc"))
	}
	if ent {
		// Nor when an operation of the batch could start past limM: operations without escapes output at most
		// 32 literals and 64 bytes, and each escape adds at most 256.
		x, y := GP64(), GP64()
		MOVQ(sEsc, x)
		SHLQ(U8(8), x)
		MOVQ(m, y)
		SHLQ(U8(7), y)
		ADDQ(y, x)
		ADDQ(d, x)
		CMPQ(x, limM)
		JG(LabelRef(name + "_execc"))
	}

	pattern := func(row reg.GPVirtual, m Mem, out reg.Register) {
		tp := GP64()
		LEAQ(tab, tp)
		SHLQ(U8(5), row)
		VMOVDQU64(Mem{Base: tp, Index: row, Scale: 1}, out)
		VPERMB(m, out, out)
	}
	var outOfLine []func()
	// copyLoop runs the operations of the batch. With check, offsets beyond the position are clamped to it:
	// in a branch out of the loop, which our encoders never need, and for delta references with a move.
	copyLoop := func(ln string, check bool) {
		j := GP64()
		XORQ(j, j)
		// With ent, the distance of the phrase book from dst.
		var bk reg.GPVirtual
		if ent {
			bk = GP64()
			MOVQ(bookM, bk)
		}

		// 64 also aligns the function to 64, so the loop's place in cache lines is the same in every build.
		PCALIGN(Imm(64))
		Label(ln + "_loop")
		if ent && check {
			CMPQ(d, limM)
			JG(LabelRef(ln + "_stop"))
		}
		t := GP64()
		// With wide, the match length comes from the expansion, and only the raise needs the length code.
		switch {
		case ent:
			if flat {
				MOVBQZX(at(tokx, j, 1), t)
			}
		case !wide || flat && delta:
			MOVBQZX(at(Mem{Base: tok}, j, 1), t)
		}
		var lv, rv reg.VecVirtual
		var ry reg.Register
		if wide {
			lv = ZMM()
		} else {
			lv = YMM()
		}
		VMOVDQU64(Mem{Base: litp}, lv)
		var dr, rs reg.GPVirtual
		if delta {
			// The references use the offset from before this operation, clamped to the position.
			dr, rs = GP64(), GP64()
			if wide {
				// Loading the 32-byte references clears the upper half, so only the first 32 literals add.
				rv = ZMM()
				ry = rv.AsY()
			} else {
				rv = YMM()
				ry = rv
			}
			MOVQ(last, dr)
			if flat {
				// Raised to 32 first. The position is at least 32, so the references don't repeat.
				c := GP64()
				MOVL(U32(simdMaxLen), c.As32())
				CMPQ(dr, c)
				CMOVQCS(c, dr)
			}
			if check {
				CMPQ(dr, d)
				CMOVQHI(d, dr)
			}
			MOVQ(d, rs)
			SUBQ(dr, rs)
			if !flat {
				CMPQ(dr, U8(simdMaxLen))
				JB(LabelRef(ln + "_dpattern"))
			}
			VMOVDQU64(Mem{Base: dst, Index: rs, Scale: 1}, ry)
			if !flat {
				Label(ln + "_dadd")
			}
			VPADDB(rv, lv, lv)
		}
		VMOVDQU64(lv, Mem{Base: dst, Index: d, Scale: 1})
		llv, o := GP64(), GP64()
		if wide {
			MOVWQZX(at(llx, j, 2), llv)
		} else {
			MOVBQZX(at(llx, j, 1), llv)
		}
		MOVL(at(offx, j, 4), o.As32())
		if wide {
			CMPQ(llv, U8(64))
			JA(LabelRef(ln + "_litlong"))
		} else if esc == simdEscBranch {
			CMPQ(llv, U8(simdMaxLen+1))
			JE(LabelRef(ln + "_litlong"))
		}
		Label(ln + "_litback")
		ADDQ(llv, d)
		ADDQ(llv, litp)
		if delta {
			MOVQ(o, last)
		}
		if flat && (delta || ent) {
			// Without delta, the expansion raised the offset. Entries have code 0 here, so they aren't raised.
			SHRQ(U8(2), t)
			CMPQ(o, t)
			JB(LabelRef(ln + "_raise"))
			Label(ln + "_raised")
		}
		if check {
			// Matches copy from the offset clamped to the position.
			CMPQ(o, d)
			JA(LabelRef(ln + "_clamp"))
			Label(ln + "_clamped")
		}
		src := GP64()
		MOVQ(d, src)
		SUBQ(o, src)
		var e reg.GPVirtual
		if ent {
			// Entries copy from the phrase book: their descriptors are not 0, and their match lengths are.
			// An entry past the count of the phrase book has descriptor 0, and copies nothing as a match of 0 bytes.
			ex := GP64()
			e = GP64()
			MOVL(at(entx, j, 4), e.As32())
			MOVL(e.As32(), ex.As32())
			ANDL(U32(1<<24-1), ex.As32())
			ADDQ(bk, ex)
			TESTL(e.As32(), e.As32())
			CMOVQNE(ex, src)
		}
		srcMem := Mem{Base: dst, Index: src, Scale: 1}
		dstMem := Mem{Base: dst, Index: d, Scale: 1}
		if wide {
			// One 64-byte copy when the offset is at least the length: the source bytes it needs are all written.
			MOVWQZX(at(mlx, j, 2), t)
			CMPQ(o, t)
			JB(LabelRef(ln + "_slow"))
			mv := ZMM()
			VMOVDQU64(srcMem, mv)
			VMOVDQU64(mv, dstMem)
			CMPQ(t, U8(64))
			JA(LabelRef(ln + "_long"))
		} else {
			if !flat || !delta {
				SHRQ(U8(2), t)
			}
			if !flat {
				CMPQ(o, t)
				JB(LabelRef(ln + "_pattern"))
			}
			mv := YMM()
			VMOVDQU64(srcMem, mv)
			VMOVDQU64(mv, dstMem)
			Label(ln + "_check")
			if esc == simdEscBranch {
				CMPQ(t, U8(simdMaxLen+1))
				JE(LabelRef(ln + "_long"))
			}
		}
		Label(ln + "_next")
		ADDQ(t, d)
		if ent {
			SHRL(U8(24), e.As32())
			ADDQ(e, d)
		}
		INCQ(j)
		CMPQ(j, m)
		JB(LabelRef(ln + "_loop"))

		outOfLine = append(outOfLine, func() {
			if ent {
				// Operations from j on run in Go.
				simdOutOfLine(ln + "_stop")
				ADDQ(j, tok)
				if !delta {
					// The offset after the operations run: that of the last one, or the one before the batch.
					TESTQ(j, j)
					JZ(LabelRef(name + "_end"))
					r := GP32()
					MOVL(Mem{Base: offx.Base, Disp: offx.Disp - 4, Index: j, Scale: 4}, r)
					MOVL(r, sLast)
				}
				JMP(LabelRef(name + "_end"))
			}
			if check {
				simdOutOfLine(ln + "_clamp")
				MOVQ(d, o)
				JMP(LabelRef(ln + "_clamped"))
			}
			if !flat && !wide {
				// Taken when the clamped offset is below min(ml, 33). Row 32 is a plain copy.
				simdOutOfLine(ln + "_pattern")
				pv := YMM()
				pattern(o, srcMem, pv)
				VMOVDQU64(pv, dstMem)
				JMP(LabelRef(ln + "_check"))
			}
			if delta && !flat {
				simdOutOfLine(ln + "_dpattern")
				pattern(dr, Mem{Base: dst, Index: rs, Scale: 1}, ry)
				JMP(LabelRef(ln + "_dadd"))
			}
			if flat && (delta || ent) {
				simdRaise(ln, o, t)
			}
			if esc == simdEscBranch {
				simdEscapes(ln, func(a, b Op) { VMOVDQU64(a, b) }, dst, litp, d, llv, src, t, !flat, escp)
			}
			if !wide {
				return
			}
			// past jumps to name_past if a copy of n bytes from d would end past end: limM holds end-128.
			past := func(n reg.Register) {
				x := GP64()
				LEAQ(Mem{Base: d, Index: n, Scale: 1, Disp: -128}, x)
				CMPQ(x, limM)
				JG(LabelRef(name + "_past"))
			}
			// stepsExact copies the bytes of a match from source index src plus from on, in steps of 1<<sh bytes,
			// and then the last 1<<sh bytes up to length n, at least 1<<sh, which the offset of at least 1<<sh makes valid.
			stepsExact := func(lbl string, from int, n reg.Register, sh uint8) {
				cnt, s, od := GP64(), GP64(), GP64()
				LEAQ(Mem{Base: n, Disp: -1 - from}, cnt)
				SHRQ(U8(sh), cnt)
				LEAQ(Mem{Base: src, Disp: from}, s)
				LEAQ(Mem{Base: d, Disp: from}, od)
				JZ(LabelRef(lbl + "last"))
				Label(lbl)
				var v reg.VecVirtual = YMM()
				if sh == 6 {
					v = ZMM()
				}
				VMOVDQU64(Mem{Base: dst, Index: s, Scale: 1}, v)
				VMOVDQU64(v, Mem{Base: dst, Index: od, Scale: 1})
				ADDQ(U8(1<<sh), s)
				ADDQ(U8(1<<sh), od)
				DECQ(cnt)
				JNZ(LabelRef(lbl))
				Label(lbl + "last")
				LEAQ(Mem{Base: src, Index: n, Scale: 1, Disp: -(1 << sh)}, s)
				LEAQ(Mem{Base: d, Index: n, Scale: 1, Disp: -(1 << sh)}, od)
				VMOVDQU64(Mem{Base: dst, Index: s, Scale: 1}, v)
				VMOVDQU64(v, Mem{Base: dst, Index: od, Scale: 1})
				JMP(LabelRef(ln + "_next"))
			}
			// steps copies the bytes of an operation from from on, in steps of 1<<sh bytes, up to length n.
			// from.Disp is the first byte copied.
			steps := func(lbl string, from Mem, n reg.Register, sh uint8, back string) {
				cnt, s, od := GP64(), GP64(), GP64()
				LEAQ(Mem{Base: n, Disp: 1<<sh - 1 - from.Disp}, cnt)
				SHRQ(U8(sh), cnt)
				LEAQ(from, s)
				LEAQ(Mem{Base: d, Disp: from.Disp}, od)
				Label(lbl)
				var v reg.VecVirtual = YMM()
				if sh == 6 {
					v = ZMM()
				}
				VMOVDQU64(Mem{Base: s}, v)
				VMOVDQU64(v, Mem{Base: dst, Index: od, Scale: 1})
				ADDQ(U8(1<<sh), s)
				ADDQ(U8(1<<sh), od)
				DECQ(cnt)
				JNZ(LabelRef(lbl))
				JMP(LabelRef(back))
			}
			// Literal runs over 64.
			simdOutOfLine(ln + "_litlong")
			if ent {
				// The literals and 64 bytes after them must stay before end, or the operation runs in Go.
				x := GP64()
				LEAQ(Mem{Base: d, Index: llv, Scale: 1, Disp: -64}, x)
				CMPQ(x, limM)
				JG(LabelRef(ln + "_stop"))
			}
			steps(ln+"_litloop", Mem{Base: litp, Disp: 64}, llv, 6, ln+"_litback")
			// Matches over 64 bytes, with the offset at least the length.
			simdOutOfLine(ln + "_long")
			if ent {
				past(t)
				stepsExact(ln+"_longloop", 64, t, 6)
			} else {
				steps(ln+"_longloop", Mem{Base: dst, Index: src, Scale: 1, Disp: 64}, t, 6, ln+"_next")
			}
			// Offsets below the length: up to 32 bytes from the pattern table, longer in 32-byte steps.
			simdOutOfLine(ln + "_slow")
			if !flat {
				CMPQ(t, U8(simdMaxLen))
				JA(LabelRef(ln + "_slowlong"))
				pv := YMM()
				pattern(o, srcMem, pv)
				VMOVDQU64(pv, dstMem)
				JMP(LabelRef(ln + "_next"))
				Label(ln + "_slowlong")
				simdLongOffsetCheck(ln, o)
			}
			if ent {
				past(t)
				stepsExact(ln+"_slowloop", 0, t, 5)
			} else {
				steps(ln+"_slowloop", srcMem, t, 5, ln+"_next")
			}
		})
	}
	copyLoop(name, false)
	JMP(LabelRef(name + "_bend"))
	Label(name + "_execc")
	copyLoop(name+"_c", true)
	Label(name + "_bend")
	ADDQ(m, tok)
	CMPQ(tok, sEnd)
	JB(LabelRef(name + "_batch"))
	if ent && !delta {
		VMOVD(carry.AsX(), sLast)
	}
	if ent {
		Label(name + "_end")
	}

	stp = Load(Param("st"), GP64()).(reg.GPVirtual)
	MOVQ(d, Mem{Base: stp})
	lits := Load(litsArg, GP64())
	SUBQ(lits, litp)
	MOVQ(litp, Mem{Base: stp, Disp: 8})
	switch {
	case delta:
		MOVQ(last, Mem{Base: stp, Disp: 16})
	case ent:
		r := GP32()
		MOVL(sLast, r)
		MOVQ(r.As64(), Mem{Base: stp, Disp: 16})
	default:
		r := GP32()
		VMOVD(carry.AsX(), r)
		MOVQ(r.As64(), Mem{Base: stp, Disp: 16})
	}
	if ent {
		t0 := Load(Param("tok"), GP64())
		SUBQ(t0, tok)
		Store(tok, ReturnIndex(0))
	}
	if run {
		c := Load(Param("c"), GP64())
		SUBQ(Mem{Base: c, Disp: scTok}, tok)
		Store(tok, ReturnIndex(0))
	}
	VZEROUPPER()
	Label(name + "_ret")
	RET()
	if ent {
		Label(name + "_none")
		r, err := ReturnIndex(0).Resolve()
		if err != nil {
			panic(err)
		}
		MOVQ(U32(0), r.Addr)
		RET()
		// A match past end: the block is corrupt.
		simdOutOfLine(name + "_past")
		simdSetError()
		JMP(LabelRef(name + "_end"))
	}

	if run {
		// None of the operations fits.
		simdOutOfLine(name + "_none")
		k := Load(Param("k0"), GP64())
		Store(k, ReturnIndex(0))
		RET()
	}

	for _, f := range outOfLine {
		f()
	}
}

// genSIMDStats generates the stream checks of chunks, for multiples of 32 bytes.
// See simdTokStats, simdLLStats and simdOffStats.
func genSIMDStats() {
	TEXT("simdTokStatsAVX2", NOSPLIT, "func(b *byte, n int) (out, lit, rep, esc int, ok bool)")
	Doc("simdTokStatsAVX2 returns the token statistics of n bytes, a multiple of 32.",
		"lit and esc are counted 2 and 4 times.", "")
	Pragma("noescape")
	p, end, zero, valid := simdStatsStart()
	acc := simdZeros(4)
	out, lit, rep, esc := acc[0], acc[1], acc[2], acc[3]
	m3f, m4, m2, m1, max := simdBroadcast(0x3f), simdBroadcast(4), simdBroadcast(2), simdBroadcast(1), simdBroadcast(135)
	Label("simdTokStatsAVX2_loop")
	t, x := YMM(), YMM()
	VMOVDQU(Mem{Base: p}, t)
	VPMINUB(max, t, x)
	VPCMPEQB(t, x, x)
	VPAND(x, valid, valid)
	VPSRLW(U8(2), t, x)
	VPAND(m3f, x, x)
	simdSum(x, zero, out)
	VPAND(m2, t, x)
	simdSum(x, zero, lit)
	VPAND(m1, t, x)
	simdSum(x, zero, rep)
	// Match length code 33 has bits 7 and 2.
	VPSRLW(U8(5), t, x)
	VPAND(t, x, x)
	VPAND(m4, x, x)
	simdSum(x, zero, esc)
	simdStatsNext(p, end, "simdTokStatsAVX2_loop")
	simdStatsEnd(valid, []string{"out", "lit", "rep", "esc"}, out, lit, rep, esc)

	TEXT("simdLLStatsAVX2", NOSPLIT, "func(b *byte, n int) (sum, esc int, ok bool)")
	Doc("simdLLStatsAVX2 returns the sum of n bytes, a multiple of 32, and how many are 33.",
		"ok is false if a byte is outside 1-33.", "")
	Pragma("noescape")
	p, end, zero, valid = simdStatsStart()
	acc = simdZeros(2)
	sum, cnt := acc[0], acc[1]
	c1, c33 := simdBroadcast(1), simdBroadcast(33)
	Label("simdLLStatsAVX2_loop")
	t, x = YMM(), YMM()
	VMOVDQU(Mem{Base: p}, t)
	VPMAXUB(c1, t, x)
	VPMINUB(c33, x, x)
	VPCMPEQB(t, x, x)
	VPAND(x, valid, valid)
	VPCMPEQB(c33, t, x)
	VPAND(c1, x, x)
	simdSum(x, zero, cnt)
	simdSum(t, zero, sum)
	simdStatsNext(p, end, "simdLLStatsAVX2_loop")
	simdStatsEnd(valid, []string{"sum", "esc"}, sum, cnt)

	TEXT("simdOffStatsAVX2", NOSPLIT, "func(b *byte, n int) (sum, zeros int, ok bool)")
	Doc("simdOffStatsAVX2 returns the sum of b>>3 over n bytes, a multiple of 32, and how often it is 0.",
		"ok is false if a byte is outside 1-175.", "")
	Pragma("noescape")
	p, end, zero, valid = simdStatsStart()
	acc = simdZeros(2)
	sum, cnt = acc[0], acc[1]
	c1, c175, m1f := simdBroadcast(1), simdBroadcast(175), simdBroadcast(0x1f)
	Label("simdOffStatsAVX2_loop")
	t, x = YMM(), YMM()
	VMOVDQU(Mem{Base: p}, t)
	VPMAXUB(c1, t, x)
	VPMINUB(c175, x, x)
	VPCMPEQB(t, x, x)
	VPAND(x, valid, valid)
	VPSRLW(U8(3), t, t)
	VPAND(m1f, t, t)
	VPCMPEQB(zero, t, x)
	VPAND(c1, x, x)
	simdSum(x, zero, cnt)
	simdSum(t, zero, sum)
	simdStatsNext(p, end, "simdOffStatsAVX2_loop")
	simdStatsEnd(valid, []string{"sum", "zeros"}, sum, cnt)
}

// genSIMDStats512 generates the stream checks of chunks for any length above 0.
// The last 64 bytes are loaded masked, so lanes past the end are 0.
func genSIMDStats512() {
	TEXT("simdTokStatsAVX512", NOSPLIT, "func(b *byte, n int) (out, lit, rep, esc int, ok bool)")
	Doc("simdTokStatsAVX512 returns the token statistics of n bytes, n > 0.",
		"lit and esc are counted 2 and 4 times.", "")
	Pragma("noescape")
	p, rem, zero, bad := simdStats512Start()
	acc := simdZeros512(4)
	out, lit, rep, esc := acc[0], acc[1], acc[2], acc[3]
	m3f, m4, m2, m1, max := simdConst(0x3f3f3f3f), simdConst(0x04040404), simdConst(0x02020202), simdConst(0x01010101), simdConst(0x87878787)
	Label("simdTokStatsAVX512_loop")
	t, _ := simdStats512Load(p, rem)
	k, x := K(), ZMM()
	VPCMPUB(U8(6), max, t, k)
	KORQ(k, bad, bad)
	VPSRLW(U8(2), t, x)
	VPANDD(m3f, x, x)
	simdSum(x, zero, out)
	VPANDD(m2, t, x)
	simdSum(x, zero, lit)
	VPANDD(m1, t, x)
	simdSum(x, zero, rep)
	// Match length code 33 has bits 7 and 2.
	VPSRLW(U8(5), t, x)
	VPANDD(t, x, x)
	VPANDD(m4, x, x)
	simdSum(x, zero, esc)
	simdStats512Next(p, rem, "simdTokStatsAVX512_loop")
	simdStats512End(bad, nil, []string{"out", "lit", "rep", "esc"}, out, lit, rep, esc)

	TEXT("simdLLStatsAVX512", NOSPLIT, "func(b *byte, n int) (sum, esc int, ok bool)")
	Doc("simdLLStatsAVX512 returns the sum of n bytes, n > 0, and how many are 33.",
		"ok is false if a byte is outside 1-33.", "")
	Pragma("noescape")
	p, rem, zero, bad = simdStats512Start()
	sum := simdZeros512(1)[0]
	cnt := GP64()
	XORQ(cnt, cnt)
	c33 := simdConst(0x21212121)
	Label("simdLLStatsAVX512_loop")
	t, kv := simdStats512Load(p, rem)
	k, k2 := K(), K()
	VPCMPUB(U8(6), c33, t, kv, k)
	VPTESTNMB(t, t, kv, k2)
	KORQ(k, bad, bad)
	KORQ(k2, bad, bad)
	VPCMPEQB(c33, t, k)
	simdCount(k, cnt)
	x = ZMM()
	VPSADBW(zero, t, x)
	VPADDQ(x, sum, sum)
	simdStats512Next(p, rem, "simdLLStatsAVX512_loop")
	simdStats512End(bad, cnt, []string{"sum", "esc"}, sum)

	TEXT("simdOffStatsAVX512", NOSPLIT, "func(b *byte, n int) (sum, zeros int, ok bool)")
	Doc("simdOffStatsAVX512 returns the sum of b>>3 over n bytes, n > 0, and how often it is 0.",
		"ok is false if a byte is outside 1-175.", "")
	Pragma("noescape")
	p, rem, zero, bad = simdStats512Start()
	sum = simdZeros512(1)[0]
	cnt = GP64()
	XORQ(cnt, cnt)
	c175, m1f := simdConst(0xafafafaf), simdConst(0x1f1f1f1f)
	Label("simdOffStatsAVX512_loop")
	t, kv = simdStats512Load(p, rem)
	k, k2 = K(), K()
	VPCMPUB(U8(6), c175, t, kv, k)
	VPTESTNMB(t, t, kv, k2)
	KORQ(k, bad, bad)
	KORQ(k2, bad, bad)
	x = ZMM()
	VPSRLW(U8(3), t, x)
	VPANDD(m1f, x, x)
	VPTESTNMB(x, x, kv, k)
	simdCount(k, cnt)
	VPSADBW(zero, x, x)
	VPADDQ(x, sum, sum)
	simdStats512Next(p, rem, "simdOffStatsAVX512_loop")
	simdStats512End(bad, cnt, []string{"sum", "zeros"}, sum)
}

func simdStats512Start() (p, rem reg.GPVirtual, zero reg.VecVirtual, bad reg.OpmaskVirtual) {
	p, rem = GP64(), GP64()
	Load(Param("b"), p)
	Load(Param("n"), rem)
	zero, bad = ZMM(), K()
	VPXORD(zero, zero, zero)
	KXORQ(bad, bad, bad)
	return p, rem, zero, bad
}

func simdZeros512(n int) []reg.VecVirtual {
	v := make([]reg.VecVirtual, n)
	for i := range v {
		v[i] = ZMM()
		VPXORD(v[i], v[i], v[i])
	}
	return v
}

// simdStats512Load loads up to 64 bytes at p, and returns them and their lanes.
func simdStats512Load(p, rem reg.GPVirtual) (reg.VecVirtual, reg.OpmaskVirtual) {
	n, c := GP64(), GP64()
	// BZHI only reads the low byte of the length.
	MOVL(U32(64), n.As32())
	CMPQ(rem, n)
	CMOVQLT(rem, n)
	MOVQ(I32(-1), c)
	BZHIQ(n, c, c)
	k, t := K(), ZMM()
	KMOVQ(c, k)
	VMOVDQU8_Z(Mem{Base: p}, k, t)
	return t, k
}

// simdCount adds the number of lanes in k to cnt.
func simdCount(k reg.OpmaskVirtual, cnt reg.GPVirtual) {
	r := GP64()
	KMOVQ(k, r)
	POPCNTQ(r, r)
	ADDQ(r, cnt)
}

func simdStats512Next(p, rem reg.GPVirtual, loop string) {
	ADDQ(U8(64), p)
	SUBQ(U8(64), rem)
	JG(LabelRef(loop))
}

// simdHSum512 returns the sum of the quadwords of v.
func simdHSum512(v reg.VecVirtual) reg.GPVirtual {
	y, x, x2 := YMM(), XMM(), XMM()
	VEXTRACTI64X4(U8(1), v, y)
	VPADDQ(y, v.AsY(), y)
	VEXTRACTI32X4(U8(1), y, x)
	VPADDQ(x, y.AsX(), x)
	VPSHUFD(U8(0x4e), x, x2)
	VPADDQ(x2, x, x)
	r := GP64()
	VMOVQ(x, r)
	return r
}

// simdStats512End stores the sums of the quadwords of the accumulators in their results,
// followed by cnt if not nil, and whether no lane was bad in ok.
func simdStats512End(bad reg.OpmaskVirtual, cnt reg.GPVirtual, names []string, accs ...reg.VecVirtual) {
	KORTESTQ(bad, bad)
	ok := GP8()
	SETEQ(ok)
	Store(ok, Return("ok"))
	for i, v := range accs {
		Store(simdHSum512(v), Return(names[i]))
	}
	if cnt != nil {
		Store(cnt, Return(names[len(names)-1]))
	}
	VZEROUPPER()
	RET()
}

func simdStatsStart() (p, end reg.GPVirtual, zero, valid reg.VecVirtual) {
	p, end = GP64(), GP64()
	Load(Param("b"), p)
	Load(Param("n"), end)
	ADDQ(p, end)
	zero, valid = YMM(), YMM()
	VPXOR(zero, zero, zero)
	VPCMPEQB(valid, valid, valid)
	return p, end, zero, valid
}

func simdZeros(n int) []reg.VecVirtual {
	v := make([]reg.VecVirtual, n)
	for i := range v {
		v[i] = YMM()
		VPXOR(v[i], v[i], v[i])
	}
	return v
}

func simdBroadcast(c byte) reg.VecVirtual {
	r, x, y := GP32(), XMM(), YMM()
	MOVL(U32(c), r)
	VMOVD(r, x)
	VPBROADCASTB(x, y)
	return y
}

// simdSum adds the sums of each 8 bytes of x to the quadwords of acc. x is overwritten.
func simdSum(x, zero, acc reg.VecVirtual) {
	VPSADBW(zero, x, x)
	VPADDQ(x, acc, acc)
}

func simdStatsNext(p, end reg.GPVirtual, loop string) {
	ADDQ(U8(32), p)
	CMPQ(p, end)
	JB(LabelRef(loop))
}

// simdStatsEnd stores the sums of the quadwords of the accumulators in their results,
// and whether all bytes were valid in ok.
func simdStatsEnd(valid reg.VecVirtual, names []string, accs ...reg.VecVirtual) {
	m := GP32()
	VPMOVMSKB(valid, m)
	CMPL(m, U32(0xffffffff))
	ok := GP8()
	SETEQ(ok)
	Store(ok, Return("ok"))
	for i, v := range accs {
		x, y := XMM(), XMM()
		VEXTRACTI128(U8(1), v, x)
		VPADDQ(x, v.AsX(), x)
		VPSHUFD(U8(0x4e), x, y)
		VPADDQ(y, x, x)
		r := GP64()
		MOVQ(x, r)
		Store(r, Return(names[i]))
	}
	VZEROUPPER()
	RET()
}

// simdOutOfLine starts a path that a loop jumps to, aligned to 64 bytes.
// It follows an unconditional jump, so the padding never runs.
func simdOutOfLine(label string) {
	PCALIGN(Imm(64))
	Label(label)
}
