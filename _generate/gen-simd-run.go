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
	"go/token"
	"go/types"

	. "github.com/honeycombio/avo/build"
	. "github.com/honeycombio/avo/operand"
	"github.com/honeycombio/avo/reg"
)

// The offsets of the simdChunk fields, which TestSIMDChunkLayout checks.
const (
	scTok     = 0
	scLL      = 24
	scOffc    = 48
	scEsc     = 72
	scRaw     = 96
	scOut     = 160
	scLit     = 168
	scOff     = 176
	scNEsc    = 184
	scLLEsc   = 192
	scSumLL   = 200
	scSumEsc  = 208
	scBits    = 216
	scCounted = 224
	scCut     = 232
)

func init() {
	// A stand-in, as for simdStreams.
	tn := types.NewTypeName(token.NoPos, nil, "simdChunk", nil)
	types.NewNamed(tn, types.NewStruct(nil, nil), nil)
	types.Universe.Insert(tn)
}

// genSIMDRun generates the functions that count the streams of a chunk, and the loops of genSIMDExec that check
// from these counts that the chunk fits.
func genSIMDRun(tab, ptab, lowb, iota, otab Mem) {
	genSIMDCount("simdCountTokAVX2", scTok, 0, 0, 1)
	genSIMDCount("simdCountLLAVX2", scLL, scLit, 1, 3)
	genSIMDCount("simdCountOffcAVX2", scOffc, scOff, 3, 7)
	genSIMDCount("simdCountEscAVX2", scEsc, scNEsc, 7, 15)
	genSIMDCount512("simdCountTokAVX512", scTok, 0, 0, 1)
	genSIMDCount512("simdCountLLAVX512", scLL, scLit, 1, 3)
	genSIMDCount512("simdCountOffcAVX512", scOffc, scOff, 3, 7)
	genSIMDCount512("simdCountEscAVX512", scEsc, scNEsc, 7, 15)
	kinds := []struct {
		name        string
		delta, flat bool
	}{{"simdRun", false, false}, {"simdRunDelta", true, false}, {"simdRunFlat", false, true}, {"simdRunFlatDelta", true, true}}
	for _, k := range kinds {
		genSIMDExec(k.name+"AVX2", k.delta, k.flat, true, simdEscBranch, tab, otab)
		genSIMDExec(k.name+"AVX2NoEsc", k.delta, k.flat, true, simdEscNone, tab, otab)
	}
	for _, k := range kinds {
		genSIMDExec512(k.name+"AVX512", k.delta, k.flat, true, simdEscBranch, ptab, lowb, iota, otab)
		genSIMDExec512(k.name+"AVX512NoEsc", k.delta, k.flat, true, simdEscNone, ptab, lowb, iota, otab)
		genSIMDExec512(k.name+"AVX512Esc", k.delta, k.flat, true, simdEscWide, ptab, lowb, iota, otab)
	}
}

// genSIMDCount generates a function that counts the values of the stream at offset stream of a simdChunk, to its
// last byte, and leaves the counts in the chunk. need is the offset of the number of values, or 0 for all of the stream.
// The streams are counted in order: counted must be before, and becomes after if all values are valid, else 0.
func genSIMDCount(name string, stream, need, before, after int) {
	field, p, n := simdCountStart(name, stream, need, before)

	// adj is how much the bytes 1 that fill rows add to the sums, negated.
	fill := stream == scLL || stream == scOffc
	var adj reg.GPVirtual
	zero, valid := YMM(), YMM()
	VPXOR(zero, zero, zero)
	var acc []reg.VecVirtual
	var ones, c1, c2, c3, c4 reg.VecVirtual
	switch stream {
	case scTok:
		acc = simdZeros(4)
		c3, c2, c1, ones, c4 = simdBroadcast(0x3f), simdBroadcast(4), simdBroadcast(2), simdBroadcast(1), simdBroadcast(135)
	case scLL:
		acc = simdZeros(2)
		ones, c1 = simdBroadcast(1), simdBroadcast(33)
	case scOffc:
		acc = simdZeros(1)
		ones, c1, c2 = simdBroadcast(1), simdBroadcast(175), simdBroadcast(0x1f)
	case scEsc:
		acc = simdZeros(1)
	}
	if stream != scEsc {
		VPCMPEQB(valid, valid, valid)
	}
	if fill {
		adj = GP64()
		XORQ(adj, adj)
	}
	row := func(t reg.VecVirtual) {
		x := YMM()
		check := func(lo, hi reg.VecVirtual) {
			y := t
			if lo != nil {
				VPMAXUB(lo, y, x)
				y = x
			}
			VPMINUB(hi, y, x)
			VPCMPEQB(t, x, x)
			VPAND(x, valid, valid)
		}
		switch stream {
		case scTok:
			check(nil, c4)
			VPSRLW(U8(2), t, x)
			VPAND(c3, x, x)
			simdSum(x, zero, acc[0])
			VPAND(c1, t, x)
			simdSum(x, zero, acc[1])
			VPAND(ones, t, x)
			simdSum(x, zero, acc[2])
			// Match length code 33 has bits 7 and 2.
			VPSRLW(U8(5), t, x)
			VPAND(t, x, x)
			VPAND(c2, x, x)
			simdSum(x, zero, acc[3])
		case scLL:
			check(ones, c1)
			VPCMPEQB(c1, t, x)
			VPAND(ones, x, x)
			simdSum(x, zero, acc[1])
			simdSum(t, zero, acc[0])
		case scOffc:
			// The raw bits of symbol s are max(s>>3, 1) - 1.
			check(ones, c1)
			VPSRLW(U8(3), t, x)
			VPAND(c2, x, x)
			VPMAXUB(ones, x, x)
			simdSum(x, zero, acc[0])
		case scEsc:
			simdSum(t, zero, acc[0])
		}
	}

	// The last 1 to 15 bytes, in the first half of a row. The registers are the same in all functions, so that one proof covers them.
	r := reg.RSI
	MOVQ(n, r)
	ANDQ(U8(15), r)
	JZ(LabelRef(name + "_row16"))
	SUBQ(r, n)
	{
		q, lo, hi, s, x := reg.RDI, reg.R8, reg.RDI, reg.R9, reg.R10
		LEAQ(Mem{Base: p, Index: n, Scale: 1}, q)
		f := reg.R11
		if fill {
			LEAQ(Mem{Base: r, Disp: -32}, adj)
			MOVQ(U64(0x0101010101010101), f)
		}
		fillLow := func() {
			if fill {
				MOVQ(r, s)
				SHLQ(U8(3), s)
				SHLXQ(s, f, x)
				ORQ(x, lo)
				MOVQ(f, hi)
			} else {
				XORQ(hi, hi)
			}
		}
		// r is n mod 16. A byte at i of the 4 or 8 that end the stream goes to its place by a shift.
		CMPQ(r, U8(8))
		JAE(LabelRef(name + "_tail8"))
		CMPQ(r, U8(4))
		JAE(LabelRef(name + "_tail4"))
		MOVBQZX(Mem{Base: q}, lo)
		MOVQ(r, s)
		SHRQ(U8(1), s)
		MOVBQZX(Mem{Base: q, Index: s, Scale: 1}, x)
		SHLQ(U8(3), s)
		SHLXQ(s, x, x)
		ORQ(x, lo)
		MOVBQZX(Mem{Base: q, Index: r, Scale: 1, Disp: -1}, x)
		LEAQ(Mem{Base: r, Disp: -1}, s)
		SHLQ(U8(3), s)
		SHLXQ(s, x, x)
		ORQ(x, lo)
		fillLow()
		JMP(LabelRef(name + "_tail"))
		Label(name + "_tail4")
		MOVL(Mem{Base: q}, lo.As32())
		MOVL(Mem{Base: q, Index: r, Scale: 1, Disp: -4}, x.As32())
		LEAQ(Mem{Base: r, Disp: -4}, s)
		SHLQ(U8(3), s)
		SHLXQ(s, x, x)
		ORQ(x, lo)
		fillLow()
		JMP(LabelRef(name + "_tail"))
		Label(name + "_tail8")
		MOVQ(Mem{Base: q}, lo)
		MOVQ(Mem{Base: q, Index: r, Scale: 1, Disp: -8}, hi)
		MOVQ(U32(15), s)
		SUBQ(r, s)
		SHLQ(U8(3), s)
		SHRXQ(s, hi, hi)
		SHRQ(U8(8), hi)
		if fill {
			// The count of a shift is taken modulo 64.
			MOVQ(r, s)
			SHLQ(U8(3), s)
			SHLXQ(s, f, x)
			ORQ(x, hi)
		}
		Label(name + "_tail")
		t, h := YMM(), XMM()
		VMOVQ(lo, t.AsX())
		VMOVQ(hi, h)
		VPUNPCKLQDQ(h, t.AsX(), t.AsX())
		if fill {
			VINSERTI128(U8(1), ones.AsX(), t, t)
		}
		row(t)
	}
	Label(name + "_row16")
	TESTQ(U32(16), n)
	JZ(LabelRef(name + "_rows"))
	{
		t := YMM()
		VMOVDQU(Mem{Base: p}, t.AsX())
		if fill {
			VINSERTI128(U8(1), ones.AsX(), t, t)
			SUBQ(U8(16), adj)
		}
		row(t)
		ADDQ(U8(16), p)
		SUBQ(U8(16), n)
	}
	Label(name + "_rows")
	TESTQ(n, n)
	JZ(LabelRef(name + "_sums"))
	Label(name + "_loop")
	t := YMM()
	VMOVDQU(Mem{Base: p}, t)
	row(t)
	ADDQ(U8(32), p)
	SUBQ(U8(32), n)
	JNZ(LabelRef(name + "_loop"))

	Label(name + "_sums")
	sum := make([]reg.GPVirtual, len(acc))
	for i, v := range acc {
		x, y := XMM(), XMM()
		VEXTRACTI128(U8(1), v, x)
		VPADDQ(x, v.AsX(), x)
		VPSHUFD(U8(0x4e), x, y)
		VPADDQ(y, x, x)
		sum[i] = GP64()
		MOVQ(x, sum[i])
	}
	switch stream {
	case scTok:
		MOVQ(sum[0], field(scOut))
		SHRQ(U8(1), sum[1])
		MOVQ(sum[1], field(scLit))
		off := GP64()
		MOVQ(field(scTok+8), off)
		SUBQ(sum[2], off)
		MOVQ(off, field(scOff))
		SHRQ(U8(2), sum[3])
		MOVQ(sum[3], field(scNEsc))
	case scLL:
		ADDQ(adj, sum[0])
		MOVQ(sum[0], field(scSumLL))
		MOVQ(sum[1], field(scLLEsc))
		ADDQ(field(scNEsc), sum[1])
		MOVQ(sum[1], field(scNEsc))
	case scOffc:
		// Every value counts 1 too many.
		ADDQ(adj, sum[0])
		SUBQ(field(scOff), sum[0])
		MOVQ(sum[0], field(scBits))
	case scEsc:
		MOVQ(sum[0], field(scSumEsc))
	}
	k := GP64()
	if stream == scEsc {
		// Escapes may be any value.
		MOVQ(U32(after), k)
	} else {
		m, z := GP32(), GP64()
		VPMOVMSKB(valid, m)
		MOVQ(U32(after), k)
		XORQ(z, z)
		CMPL(m, U32(0xffffffff))
		CMOVQNE(z, k)
	}
	simdCountEnd(name, need, k, field)
}

// simdCountStart generates the start of a function of genSIMDCount: the field of c at an offset, and the address and
// the number of the values to count.
func simdCountStart(name string, stream, need, before int) (field func(off int) Mem, p, n reg.GPVirtual) {
	TEXT(name, NOSPLIT, "func(c *simdChunk)")
	Doc(name+" counts a stream of c, after those before it, and leaves the counts in c.", "")
	Pragma("noescape")
	c := Load(Param("c"), GP64())
	field = func(off int) Mem { return Mem{Base: c, Disp: off} }
	p, n = GP64(), GP64()
	if need == 0 {
		MOVQ(field(stream+8), n)
	} else {
		CMPQ(field(scCounted), U8(before))
		JNE(LabelRef(name + "_bad"))
		MOVQ(field(need), n)
		CMPQ(n, field(stream+8))
		JHI(LabelRef(name + "_bad"))
	}
	MOVQ(field(stream), p)
	return field, p, n
}

// simdCountEnd generates the end of a function of genSIMDCount. k is the new value of counted.
func simdCountEnd(name string, need int, k reg.GPVirtual, field func(off int) Mem) {
	MOVQ(k, field(scCounted))
	VZEROUPPER()
	RET()
	if need != 0 {
		Label(name + "_bad")
		MOVQ(U32(0), field(scCounted))
		RET()
	}
}

// genSIMDCount512 is genSIMDCount with AVX-512. The last 64 bytes are loaded masked, so lanes past the end are 0.
func genSIMDCount512(name string, stream, need, before, after int) {
	field, p, n := simdCountStart(name, stream, need, before)
	zero, bad := ZMM(), K()
	VPXORD(zero, zero, zero)
	KXORQ(bad, bad, bad)
	var acc []reg.VecVirtual
	var c1, c2, c3, c4 reg.VecVirtual
	// cnt counts the escapes of scLL, and the symbols of scOffc whose top 5 bits are 0.
	var cnt reg.GPVirtual
	switch stream {
	case scTok:
		acc = simdZeros512(4)
		c1, c2, c3, c4 = simdConst(0x02020202), simdConst(0x01010101), simdConst(0x04040404), simdConst(0x3f3f3f3f)
	case scOffc:
		acc = simdZeros512(1)
		c1 = simdConst(0x1f1f1f1f)
	default:
		acc = simdZeros512(1)
	}
	if stream == scLL || stream == scOffc {
		cnt = GP64()
		XORQ(cnt, cnt)
	}
	// The highest valid value. Escapes may be any value.
	var most reg.VecVirtual
	switch stream {
	case scTok:
		most = simdConst(0x87878787)
	case scLL:
		most = simdConst(0x21212121)
	case scOffc:
		most = simdConst(0xafafafaf)
	}
	TESTQ(n, n)
	JZ(LabelRef(name + "_sums"))
	Label(name + "_loop")
	t, kv := simdStats512Load(p, n)
	if most != nil {
		k := K()
		VPCMPUB(U8(6), most, t, k)
		KORQ(k, bad, bad)
	}
	if cnt != nil {
		// 0 isn't valid either.
		k := K()
		VPTESTNMB(t, t, kv, k)
		KORQ(k, bad, bad)
	}
	x := ZMM()
	switch stream {
	case scTok:
		VPSRLW(U8(2), t, x)
		VPANDD(c4, x, x)
		simdSum(x, zero, acc[0])
		VPANDD(c1, t, x)
		simdSum(x, zero, acc[1])
		VPANDD(c2, t, x)
		simdSum(x, zero, acc[2])
		// Match length code 33 has bits 7 and 2.
		VPSRLW(U8(5), t, x)
		VPANDD(t, x, x)
		VPANDD(c3, x, x)
		simdSum(x, zero, acc[3])
	case scLL:
		k := K()
		VPCMPEQB(most, t, k)
		simdCount(k, cnt)
		simdSum(t, zero, acc[0])
	case scOffc:
		VPSRLW(U8(3), t, x)
		VPANDD(c1, x, x)
		k := K()
		VPTESTNMB(x, x, kv, k)
		simdCount(k, cnt)
		simdSum(x, zero, acc[0])
	case scEsc:
		simdSum(t, zero, acc[0])
	}
	simdStats512Next(p, n, name+"_loop")

	Label(name + "_sums")
	sum := make([]reg.GPVirtual, len(acc))
	for i, v := range acc {
		sum[i] = simdHSum512(v)
	}
	switch stream {
	case scTok:
		MOVQ(sum[0], field(scOut))
		SHRQ(U8(1), sum[1])
		MOVQ(sum[1], field(scLit))
		off := GP64()
		MOVQ(field(scTok+8), off)
		SUBQ(sum[2], off)
		MOVQ(off, field(scOff))
		SHRQ(U8(2), sum[3])
		MOVQ(sum[3], field(scNEsc))
	case scLL:
		MOVQ(sum[0], field(scSumLL))
		MOVQ(cnt, field(scLLEsc))
		ADDQ(field(scNEsc), cnt)
		MOVQ(cnt, field(scNEsc))
	case scOffc:
		// The raw bits of symbol s are max(s>>3, 1) - 1.
		ADDQ(cnt, sum[0])
		SUBQ(field(scOff), sum[0])
		MOVQ(sum[0], field(scBits))
	case scEsc:
		MOVQ(sum[0], field(scSumEsc))
	}
	k, z := GP64(), GP64()
	MOVQ(U32(after), k)
	XORQ(z, z)
	KORTESTQ(bad, bad)
	CMOVQNE(z, k)
	simdCountEnd(name, need, k, field)
}

// simdRunStart generates the check of a loop that takes a chunk, from the counts that the simdCount functions left in it:
// the streams, the literals and the output must have room for the operations, whatever Go code did.
// It sets the registers of the loop to run operations k0 to the returned number, whose stream positions it finds itself.
// If the others end too close to the end of dst, c.cut then holds their stream positions.
// The loop returns -1 if it ran none because the chunk does not fit.
// The escape cursor is in the slot of the result until the loop is done.
func simdRunStart(name string, flat bool, esc simdEsc, otab Mem, dst, litp, tok, llp, ocp, raw, end, d, last, pos reg.GPVirtual) {
	refuse := LabelRef(name + "_refuse")
	c := Load(Param("c"), GP64())
	field := func(off int) Mem { return Mem{Base: c, Disp: off} }
	dstLen, litLen := simdAddr(Param("dst").Len()), simdAddr(Param("lits").Len())
	t, x := GP64(), GP64()
	Comment("All streams are counted, and hold only valid values.")
	CMPQ(field(scCounted), U8(15))
	JNE(refuse)
	if esc == simdEscNone {
		CMPQ(field(scNEsc), U8(0))
		JNE(refuse)
	}
	Comment("Every stream is readable for 8 bytes past its values.")
	n := GP64()
	MOVQ(field(scTok+8), n)
	LEAQ(Mem{Base: n, Disp: 8}, t)
	CMPQ(t, field(scTok+16))
	JGT(refuse)
	for _, s := range [][2]int{{scLit, scLL}, {scOff, scOffc}, {scNEsc, scEsc}} {
		MOVQ(field(s[0]), t)
		ADDQ(U8(8), t)
		CMPQ(t, field(s[1]+8))
		JGT(refuse)
	}
	MOVQ(field(scBits), t)
	SHRQ(U8(3), t)
	ADDQ(U8(8), t)
	CMPQ(t, field(scRaw+8))
	JGT(refuse)
	Comment("lim is the most literals that the operations use: escapes are at most 255 each. e is where the output ends.")
	lim, e := GP64(), GP64()
	MOVQ(field(scLLEsc), t)
	MOVQ(t, lim)
	SHLQ(U8(8), lim)
	SUBQ(t, lim)
	MOVQ(field(scSumEsc), x)
	CMPQ(lim, x)
	CMOVQHI(x, lim)
	MOVQ(field(scOut), e)
	ADDQ(x, e)
	MOVQ(field(scSumLL), x)
	ADDQ(x, lim)
	ADDQ(x, e)
	MOVQ(field(scTok), tok)
	st := Load(Param("st"), GP64())
	MOVQ(Mem{Base: st, Disp: 8}, t)
	MOVQ(litLen, x)
	CMPQ(t, x)
	JHI(refuse)
	ADDQ(t, lim)
	CMPQ(Mem{Base: st, Disp: 16}, U8(0))
	JEQ(refuse)
	MOVQ(Mem{Base: st}, t)
	MOVQ(dstLen, x)
	CMPQ(t, x)
	JHI(refuse)
	ADDQ(t, e)
	k0 := Load(Param("k0"), GP64())
	li, oi, gi := GP64(), GP64(), GP64()
	var save [4]Mem
	if flat {
		CMPQ(t, U8(simdMaxLen))
		JCS(refuse)
		for i := range save {
			save[i] = AllocLocal(8)
		}
		Comment("li, oi, gi and pos are the stream positions of operation k0.")
		XORQ(li, li)
		XORQ(oi, oi)
		XORQ(gi, gi)
		XORQ(pos, pos)
		TESTQ(k0, k0)
		JNZ(LabelRef(name + "_head"))
		Label(name + "_headdone")
	} else {
		TESTQ(k0, k0)
		JNZ(refuse)
		TESTQ(t, t)
		JZ(LabelRef(name + "_first"))
		Label(name + "_firstok")
	}
	Comment("64 bytes past the literals are readable.")
	ADDQ(U8(64), lim)
	MOVQ(litLen, x)
	CMPQ(lim, x)
	JHI(refuse)
	limit := GP64()
	MOVQ(dstLen, limit)
	SUBQ(U8(64), limit)
	CMPQ(e, limit)
	JGT(LabelRef(name + "_split"))

	Label(name + "_fits")
	Comment("The operations from k0 to n run.")
	LEAQ(Mem{Base: tok, Index: n, Scale: 1}, end)
	if !flat {
		// Set early, and with registers of its own for the split below, it has avo choose the registers of the flat loops, so
		// that one proof covers this code in all of them.
		XORQ(pos, pos)
	}
	MOVQ(field(scLL), llp)
	MOVQ(field(scOffc), ocp)
	MOVQ(field(scRaw), raw)
	MOVQ(field(scEsc), t)
	if flat {
		ADDQ(k0, tok)
		ADDQ(li, llp)
		ADDQ(oi, ocp)
		ADDQ(gi, t)
	}
	Store(t, ReturnIndex(0))
	Load(Param("dst").Base(), dst)
	Load(Param("lits").Base(), litp)
	Load(Param("st"), st)
	MOVQ(Mem{Base: st}, d)
	ADDQ(Mem{Base: st, Disp: 8}, litp)
	MOVQ(Mem{Base: st, Disp: 16}, last)
	JMP(LabelRef(name + "_start"))

	Label(name + "_refuse")
	MOVQ(I32(-1), simdAddr(ReturnIndex(0)))
	RET()

	// nbits loads the number of raw bits of the offset symbol at i.
	nbits := func(i reg.GPVirtual) {
		MOVQ(field(scOffc), x)
		MOVBQZX(Mem{Base: x, Index: i, Scale: 1}, t)
		LEAQ(otab, x)
		MOVBQZX(Mem{Base: x, Index: t, Scale: 4, Disp: 3}, x)
	}
	load := func(stream int, i reg.GPVirtual) {
		MOVQ(field(stream), x)
		MOVBQZX(Mem{Base: x, Index: i, Scale: 1}, x)
	}
	if flat {
		Comment("Operations before k0 have run: their output and literals are not in the rest.")
		Label(name + "_head")
		CMPQ(k0, n)
		JHI(refuse)
		i := GP64()
		XORQ(i, i)
		Label(name + "_headloop")
		MOVBQZX(Mem{Base: tok, Index: i, Scale: 1}, t)
		TESTQ(U32(2), t)
		JZ(LabelRef(name + "_headlit"))
		load(scLL, li)
		INCQ(li)
		SUBQ(x, e)
		SUBQ(x, lim)
		CMPQ(x, U8(simdMaxLen+1))
		JNE(LabelRef(name + "_headlit"))
		load(scEsc, gi)
		INCQ(gi)
		SUBQ(x, e)
		SUBQ(x, lim)
		Label(name + "_headlit")
		MOVQ(t, x)
		SHRQ(U8(2), x)
		SUBQ(x, e)
		CMPQ(t, U8(4*(simdMaxLen+1)))
		JCS(LabelRef(name + "_headoff"))
		load(scEsc, gi)
		INCQ(gi)
		SUBQ(x, e)
		Label(name + "_headoff")
		TESTQ(U32(1), t)
		JNZ(LabelRef(name + "_headnext"))
		nbits(oi)
		INCQ(oi)
		ADDQ(x, pos)
		Label(name + "_headnext")
		INCQ(i)
		CMPQ(i, k0)
		JCS(LabelRef(name + "_headloop"))
		JMP(LabelRef(name + "_headdone"))
	} else {
		Comment("The first operation of a block has literals.")
		Label(name + "_first")
		MOVBQZX(Mem{Base: tok}, t)
		TESTQ(U32(2), t)
		JZ(refuse)
		JMP(LabelRef(name + "_firstok"))
	}

	Comment("Operations from the last back are left to the caller until the others end early enough.")
	Label(name + "_split")
	li2, oi2, gi2, pos2 := GP64(), GP64(), GP64(), GP64()
	if flat {
		for i, r := range []reg.GPVirtual{li, oi, gi, pos} {
			MOVQ(r, save[i])
		}
	}
	MOVQ(field(scLit), li2)
	MOVQ(field(scOff), oi2)
	MOVQ(field(scNEsc), gi2)
	MOVQ(field(scBits), pos2)
	Label(name + "_splitloop")
	CMPQ(n, k0)
	JEQ(LabelRef(name + "_splitdone"))
	DECQ(n)
	MOVBQZX(Mem{Base: tok, Index: n, Scale: 1}, t)
	MOVQ(t, x)
	SHRQ(U8(2), x)
	SUBQ(x, e)
	CMPQ(t, U8(4*(simdMaxLen+1)))
	JCS(LabelRef(name + "_splitlit"))
	DECQ(gi2)
	load(scEsc, gi2)
	SUBQ(x, e)
	Label(name + "_splitlit")
	TESTQ(U32(2), t)
	JZ(LabelRef(name + "_splitoff"))
	DECQ(li2)
	load(scLL, li2)
	SUBQ(x, e)
	CMPQ(x, U8(simdMaxLen+1))
	JNE(LabelRef(name + "_splitoff"))
	DECQ(gi2)
	load(scEsc, gi2)
	SUBQ(x, e)
	Label(name + "_splitoff")
	TESTQ(U32(1), t)
	JNZ(LabelRef(name + "_splitnext"))
	DECQ(oi2)
	nbits(oi2)
	SUBQ(x, pos2)
	Label(name + "_splitnext")
	CMPQ(e, limit)
	JGT(LabelRef(name + "_splitloop"))
	Label(name + "_splitdone")
	for i, r := range []reg.GPVirtual{li2, oi2, gi2, pos2} {
		MOVQ(r, field(scCut+8*i))
	}
	if flat {
		for i, r := range []reg.GPVirtual{li, oi, gi, pos} {
			MOVQ(save[i], r)
		}
	}
	JMP(LabelRef(name + "_fits"))
}
