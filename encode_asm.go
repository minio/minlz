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

// Renamed from encode_amd64.go, where the _amd64 filename suffix -- not the
// constraint below -- was what limited it to one architecture. The dispatch
// itself is architecture-neutral: arm64 now supplies the same encodeBlockAsm*
// symbols from asm_arm64.s.

//go:build (amd64 || arm64) && !appengine && !noasm && gc && !purego

package minlz

import (
	"sync"

	"github.com/minio/minlz/internal/race"
)

const hasAsm = true

// encodeBlock encodes a non-empty src to a guaranteed-large-enough dst. It
// assumes that the varint-encoded length of the decompressed bytes has already
// been written.
//
// It also assumes that:
//
//	len(dst) >= MaxEncodedLen(len(src)) &&
//	minNonLiteralBlockSize <= len(src) && len(src) <= maxBlockSize
func encodeBlockFast(dst, src []byte) (d int) {
	race.ReadSlice(src)
	race.WriteSlice(dst)

	switch {
	case len(src) > 2<<20:
		const sz, pool = 65536, 5
		tmp, ok := encFastPools[pool].Get().(*[sz]byte)
		if !ok {
			tmp = &[sz]byte{}
		}
		clear(tmp[:])
		race.WriteSlice(tmp[:])
		defer encFastPools[pool].Put(tmp)
		return encodeFastBlockAsm(dst, src, tmp, 0, 1)
	case len(src) > 512<<10:
		const sz, pool = 32768, 0
		tmp, ok := encFastPools[pool].Get().(*[sz]byte)
		if !ok {
			tmp = &[sz]byte{}
		}
		clear(tmp[:])
		race.WriteSlice(tmp[:])
		defer encFastPools[pool].Put(tmp)
		return encodeFastBlockAsm2MB(dst, src, tmp, 0, 1)
	case len(src) > 64<<10:
		const sz, pool = 32768, 0
		tmp, ok := encFastPools[pool].Get().(*[sz]byte)
		if !ok {
			tmp = &[sz]byte{}
		}
		clear(tmp[:])
		race.WriteSlice(tmp[:])
		defer encFastPools[pool].Put(tmp)
		return encodeFastBlockAsm512K(dst, src, tmp, 0, 1)
	case len(src) > 16<<10:
		const sz, pool = 8192, 1
		tmp, ok := encFastPools[pool].Get().(*[sz]byte)
		if !ok {
			tmp = &[sz]byte{}
		}
		clear(tmp[:])
		race.WriteSlice(tmp[:])
		defer encFastPools[pool].Put(tmp)
		return encodeFastBlockAsm64K(dst, src, tmp, 0, 1)
	case len(src) > 4<<10:
		const sz, pool = 4096, 2
		tmp, ok := encFastPools[pool].Get().(*[sz]byte)
		if !ok {
			tmp = &[sz]byte{}
		}
		clear(tmp[:])
		race.WriteSlice(tmp[:])
		defer encFastPools[pool].Put(tmp)
		return encodeFastBlockAsm16K(dst, src, tmp, 0, 1)
	case len(src) > 1<<10:
		const sz, pool = 2048, 3
		tmp, ok := encFastPools[pool].Get().(*[sz]byte)
		if !ok {
			tmp = &[sz]byte{}
		}
		clear(tmp[:])
		race.WriteSlice(tmp[:])
		defer encFastPools[pool].Put(tmp)
		return encodeFastBlockAsm4K(dst, src, tmp, 0, 1)
	case len(src) > 32:
		const sz, pool = 1024, 4
		tmp, ok := encFastPools[pool].Get().(*[sz]byte)
		if !ok {
			tmp = &[sz]byte{}
		}
		clear(tmp[:])
		race.WriteSlice(tmp[:])
		defer encFastPools[pool].Put(tmp)
		return encodeFastBlockAsm1K(dst, src, tmp, 0, 1)
	}
	return 0
}

// encodeBlock encodes a non-empty src to a guaranteed-large-enough dst. It
// assumes that the varint-encoded length of the decompressed bytes has already
// been written.
//
// It also assumes that:
//
//	len(dst) >= MaxEncodedLen(len(src)) &&
//	minNonLiteralBlockSize <= len(src) && len(src) <= maxBlockSize
func encodeBlock(dst, src []byte) (d int) {
	race.ReadSlice(src)
	race.WriteSlice(dst)

	switch {
	case len(src) > 2<<20:
		const sz, pool = 131072, 0
		tmp, ok := encPools[pool].Get().(*[sz]byte)
		if !ok {
			tmp = &[sz]byte{}
		}
		clear(tmp[:])
		race.WriteSlice(tmp[:])
		defer encPools[pool].Put(tmp)
		return encodeBlockAsm(dst, src, tmp, 0, 1)
	case len(src) > 512<<10:
		const sz, pool = 131072, 0
		tmp, ok := encPools[pool].Get().(*[sz]byte)
		if !ok {
			tmp = &[sz]byte{}
		}
		clear(tmp[:])
		race.WriteSlice(tmp[:])
		defer encPools[pool].Put(tmp)
		return encodeBlockAsm2MB(dst, src, tmp, 0, 1)
	case len(src) > 64<<10:
		const sz, pool = 65536, 2
		tmp, ok := encPools[pool].Get().(*[sz]byte)
		if !ok {
			tmp = &[sz]byte{}
		}
		clear(tmp[:])
		race.WriteSlice(tmp[:])
		defer encPools[pool].Put(tmp)
		return encodeBlockAsm512K(dst, src, tmp, 0, 1)
	case len(src) > 16<<10:
		const sz, pool = 16384, 3
		tmp, ok := encPools[pool].Get().(*[sz]byte)
		if !ok {
			tmp = &[sz]byte{}
		}
		clear(tmp[:])
		race.WriteSlice(tmp[:])
		defer encPools[pool].Put(tmp)
		return encodeBlockAsm64K(dst, src, tmp, 0, 1)
	case len(src) > 4<<10:
		const sz, pool = 8192, 4
		tmp, ok := encPools[pool].Get().(*[sz]byte)
		if !ok {
			tmp = &[sz]byte{}
		}
		clear(tmp[:])
		race.WriteSlice(tmp[:])
		defer encPools[pool].Put(tmp)
		return encodeBlockAsm16K(dst, src, tmp, 0, 1)
	case len(src) > 1<<10:
		const sz, pool = 2048, 5
		tmp, ok := encPools[pool].Get().(*[sz]byte)
		if !ok {
			tmp = &[sz]byte{}
		}
		clear(tmp[:])
		race.WriteSlice(tmp[:])
		defer encPools[pool].Put(tmp)
		return encodeBlockAsm4K(dst, src, tmp, 0, 1)
	case len(src) > minNonLiteralBlockSize:
		const sz, pool = 1024, 6
		tmp, ok := encPools[pool].Get().(*[sz]byte)
		if !ok {
			tmp = &[sz]byte{}
		}
		clear(tmp[:])
		race.WriteSlice(tmp[:])
		defer encPools[pool].Put(tmp)
		return encodeBlockAsm1K(dst, src, tmp, 0, 1)
	}
	return 0
}

// encodeBlockBetter encodes a non-empty src to a guaranteed-large-enough dst. It
// assumes that the varint-encoded length of the decompressed bytes has already
// been written.
//
// It also assumes that:
//
//	len(dst) >= MaxEncodedLen(len(src)) &&
//	minNonLiteralBlockSize <= len(src) && len(src) <= maxBlockSize
func encodeBlockBetter(dst, src []byte) (d int) {
	race.ReadSlice(src)
	race.WriteSlice(dst)

	switch {
	case len(src) > 2<<20:
		const sz, pool = 589824, 0
		tmp, ok := encBetterPools[pool].Get().(*[sz]byte)
		if !ok {
			tmp = &[sz]byte{}
		}
		clear(tmp[:])
		race.WriteSlice(tmp[:])
		defer encBetterPools[pool].Put(tmp)
		return encodeBetterBlockAsm(dst, src, tmp, 0, 1)
	case len(src) > 512<<10:
		const sz, pool = 589824, 0
		tmp, ok := encBetterPools[pool].Get().(*[sz]byte)
		if !ok {
			tmp = &[sz]byte{}
		}
		clear(tmp[:])
		race.WriteSlice(tmp[:])
		defer encBetterPools[pool].Put(tmp)
		return encodeBetterBlockAsm2MB(dst, src, tmp, 0, 1)
	case len(src) > 64<<10:
		const sz, pool = 294912, 1
		tmp, ok := encBetterPools[pool].Get().(*[sz]byte)
		if !ok {
			tmp = &[sz]byte{}
		}
		clear(tmp[:])
		race.WriteSlice(tmp[:])
		defer encBetterPools[pool].Put(tmp)
		return encodeBetterBlockAsm512K(dst, src, tmp, 0, 1)
	case len(src) > 16<<10:
		const sz, pool = 73728, 2
		tmp, ok := encBetterPools[pool].Get().(*[sz]byte)
		if !ok {
			tmp = &[sz]byte{}
		}
		clear(tmp[:])
		race.WriteSlice(tmp[:])
		defer encBetterPools[pool].Put(tmp)
		return encodeBetterBlockAsm64K(dst, src, tmp, 0, 1)
	case len(src) > 4<<10:
		const sz, pool = 36864, 3
		tmp, ok := encBetterPools[pool].Get().(*[sz]byte)
		if !ok {
			tmp = &[sz]byte{}
		}
		clear(tmp[:])
		race.WriteSlice(tmp[:])
		defer encBetterPools[pool].Put(tmp)
		return encodeBetterBlockAsm16K(dst, src, tmp, 0, 1)
	case len(src) > 1<<10:
		const sz, pool = 10240, 4
		tmp, ok := encBetterPools[pool].Get().(*[sz]byte)
		if !ok {
			tmp = &[sz]byte{}
		}
		clear(tmp[:])
		race.WriteSlice(tmp[:])
		defer encBetterPools[pool].Put(tmp)
		return encodeBetterBlockAsm4K(dst, src, tmp, 0, 1)
	case len(src) > minNonLiteralBlockSize:
		const sz, pool = 4608, 5
		tmp, ok := encBetterPools[pool].Get().(*[sz]byte)
		if !ok {
			tmp = &[sz]byte{}
		}
		clear(tmp[:])
		race.WriteSlice(tmp[:])
		defer encBetterPools[pool].Put(tmp)
		return encodeBetterBlockAsm1K(dst, src, tmp, 0, 1)
	}
	return 0
}

// encodeBlockFast encodes the block after the content in buf with encodeBlockFast.
// The size class follows buf. The smallest block is that of encodeBlockFast.
func (d *Dict) encodeBlockFast(dst, buf []byte) int {
	s0, r0 := len(d.content), d.repeat
	if dictSetupFor(LevelSuperFast, len(buf)-s0) == dictSetupB {
		return d.encodeFastAsmB(dst, buf)
	}
	if len(buf)-s0 <= 32 {
		return 0
	}
	race.ReadSlice(buf)
	race.WriteSlice(dst)
	run := func(c int, enc func(t []byte) int) int {
		return d.dictRun(dictFastAsm+c, dictSetupFor(LevelSuperFast, len(buf)-s0), buf, s0, func(w *dictWork) int { return enc(w.b) })
	}
	switch {
	case len(buf) > 2<<20:
		return run(0, func(t []byte) int { return encodeFastBlockAsm(dst, buf, (*[65536]byte)(t), s0, r0) })
	case len(buf) > 512<<10:
		return run(1, func(t []byte) int { return encodeFastBlockAsm2MB(dst, buf, (*[32768]byte)(t), s0, r0) })
	case len(buf) > 64<<10:
		return run(2, func(t []byte) int { return encodeFastBlockAsm512K(dst, buf, (*[32768]byte)(t), s0, r0) })
	case len(buf) > 16<<10:
		return run(3, func(t []byte) int { return encodeFastBlockAsm64K(dst, buf, (*[8192]byte)(t), s0, r0) })
	case len(buf) > 4<<10:
		return run(4, func(t []byte) int { return encodeFastBlockAsm16K(dst, buf, (*[4096]byte)(t), s0, r0) })
	case len(buf) > 1<<10:
		return run(5, func(t []byte) int { return encodeFastBlockAsm4K(dst, buf, (*[2048]byte)(t), s0, r0) })
	}
	return run(6, func(t []byte) int { return encodeFastBlockAsm1K(dst, buf, (*[1024]byte)(t), s0, r0) })
}

// encodeBlock encodes the block after the content in buf with encodeBlock.
func (d *Dict) encodeBlock(dst, buf []byte) int {
	s0, r0 := len(d.content), d.repeat
	if len(buf)-s0 <= minNonLiteralBlockSize {
		return 0
	}
	if dictSetupFor(LevelFastest, len(buf)-s0) == dictSetupB {
		return d.encodeBlockAsmB(dst, buf)
	}
	race.ReadSlice(buf)
	race.WriteSlice(dst)
	run := func(c int, enc func(t []byte) int) int {
		return d.dictRun(dictBlockAsm+c, dictSetupFor(LevelFastest, len(buf)-s0), buf, s0, func(w *dictWork) int { return enc(w.b) })
	}
	switch {
	case len(buf) > 2<<20:
		return run(0, func(t []byte) int { return encodeBlockAsm(dst, buf, (*[131072]byte)(t), s0, r0) })
	case len(buf) > 512<<10:
		return run(1, func(t []byte) int { return encodeBlockAsm2MB(dst, buf, (*[131072]byte)(t), s0, r0) })
	case len(buf) > 64<<10:
		return run(2, func(t []byte) int { return encodeBlockAsm512K(dst, buf, (*[65536]byte)(t), s0, r0) })
	case len(buf) > 16<<10:
		return run(3, func(t []byte) int { return encodeBlockAsm64K(dst, buf, (*[16384]byte)(t), s0, r0) })
	case len(buf) > 4<<10:
		return run(4, func(t []byte) int { return encodeBlockAsm16K(dst, buf, (*[8192]byte)(t), s0, r0) })
	case len(buf) > 1<<10:
		return run(5, func(t []byte) int { return encodeBlockAsm4K(dst, buf, (*[2048]byte)(t), s0, r0) })
	}
	return run(6, func(t []byte) int { return encodeBlockAsm1K(dst, buf, (*[1024]byte)(t), s0, r0) })
}

// encodeBlockBetter encodes the block after the content in buf with encodeBlockBetter.
func (d *Dict) encodeBlockBetter(dst, buf []byte) int {
	s0, r0 := len(d.content), d.repeat
	if len(buf)-s0 <= minNonLiteralBlockSize {
		return 0
	}
	if dictSetupFor(LevelBalanced, len(buf)-s0) == dictSetupB {
		return d.encodeBetterAsmB(dst, buf)
	}
	race.ReadSlice(buf)
	race.WriteSlice(dst)
	run := func(c int, enc func(t []byte) int) int {
		return d.dictRun(dictBetterAsm+c, dictSetupFor(LevelBalanced, len(buf)-s0), buf, s0, func(w *dictWork) int { return enc(w.b) })
	}
	switch {
	case len(buf) > 2<<20:
		return run(0, func(t []byte) int { return encodeBetterBlockAsm(dst, buf, (*[589824]byte)(t), s0, r0) })
	case len(buf) > 512<<10:
		return run(1, func(t []byte) int { return encodeBetterBlockAsm2MB(dst, buf, (*[589824]byte)(t), s0, r0) })
	case len(buf) > 64<<10:
		return run(2, func(t []byte) int { return encodeBetterBlockAsm512K(dst, buf, (*[294912]byte)(t), s0, r0) })
	case len(buf) > 16<<10:
		return run(3, func(t []byte) int { return encodeBetterBlockAsm64K(dst, buf, (*[73728]byte)(t), s0, r0) })
	case len(buf) > 4<<10:
		return run(4, func(t []byte) int { return encodeBetterBlockAsm16K(dst, buf, (*[36864]byte)(t), s0, r0) })
	case len(buf) > 1<<10:
		return run(5, func(t []byte) int { return encodeBetterBlockAsm4K(dst, buf, (*[10240]byte)(t), s0, r0) })
	}
	return run(6, func(t []byte) int { return encodeBetterBlockAsm1K(dst, buf, (*[4608]byte)(t), s0, r0) })
}

// encodeFastAsmB encodes the block after the content in buf at LevelSuperFast with setup B.
func (d *Dict) encodeFastAsmB(dst, buf []byte) int {
	s0, r0 := len(d.content), d.repeat
	// Smaller blocks make the size limit of the encoders negative.
	if len(buf)-s0 < 19 {
		return 0
	}
	race.ReadSlice(buf)
	race.WriteSlice(dst)
	c := dictBClassOf(len(buf) - s0)
	dt := d.dictBContent(dictBLong)
	race.ReadSlice(dt)
	return dictBRun(dictBSuperFast, c, func(t []uint32) int {
		race.WriteSlice(t)
		switch c {
		case 0:
			return encodeFastBlockDictBAsm1K(dst, buf, (*[1 << 9]uint32)(t), dt, s0, r0)
		case 1:
			return encodeFastBlockDictBAsm4K(dst, buf, (*[1 << 10]uint32)(t), dt, s0, r0)
		case 2:
			return encodeFastBlockDictBAsm16K(dst, buf, (*[1 << 11]uint32)(t), dt, s0, r0)
		}
		return encodeFastBlockDictBAsm64K(dst, buf, (*[1 << 12]uint32)(t), dt, s0, r0)
	})
}

// encodeBlockAsmB encodes the block after the content in buf at LevelFastest with setup B.
func (d *Dict) encodeBlockAsmB(dst, buf []byte) int {
	s0, r0 := len(d.content), d.repeat
	race.ReadSlice(buf)
	race.WriteSlice(dst)
	c := dictBClassOf(len(buf) - s0)
	dt := d.dictBContent(dictBLong)
	race.ReadSlice(dt)
	return dictBRun(dictBFastest, c, func(t []uint32) int {
		race.WriteSlice(t)
		switch c {
		case 0:
			return encodeBlockDictBAsm1K(dst, buf, (*[1 << 9]uint32)(t), dt, s0, r0)
		case 1:
			return encodeBlockDictBAsm4K(dst, buf, (*[1 << 10]uint32)(t), dt, s0, r0)
		case 2:
			return encodeBlockDictBAsm16K(dst, buf, (*[1 << 12]uint32)(t), dt, s0, r0)
		}
		return encodeBlockDictBAsm64K(dst, buf, (*[1 << 13]uint32)(t), dt, s0, r0)
	})
}

// encodeBetterAsmB encodes the block after the content in buf at LevelBalanced with setup B.
func (d *Dict) encodeBetterAsmB(dst, buf []byte) int {
	s0, r0 := len(d.content), d.repeat
	race.ReadSlice(buf)
	race.WriteSlice(dst)
	c := dictBClassOf(len(buf) - s0)
	dt, dts := d.dictBContent(dictBLong), d.dictBContent(dictBShort)
	race.ReadSlice(dt)
	race.ReadSlice(dts)
	return dictBRun(dictBBalanced, c, func(t []uint32) int {
		race.WriteSlice(t)
		switch c {
		case 0:
			return encodeBetterBlockDictBAsm1K(dst, buf, (*[1<<11 + 1<<8]uint32)(t), dt, dts, s0, r0)
		case 1:
			return encodeBetterBlockDictBAsm4K(dst, buf, (*[1<<12 + 1<<10]uint32)(t), dt, dts, s0, r0)
		case 2:
			return encodeBetterBlockDictBAsm16K(dst, buf, (*[1<<14 + 1<<11]uint32)(t), dt, dts, s0, r0)
		}
		return encodeBetterBlockDictBAsm64K(dst, buf, (*[1<<15 + 1<<12]uint32)(t), dt, dts, s0, r0)
	})
}

// The return codes of the assembly parsers.
const (
	simdAsmDone   = iota // the literals from pos end the block
	simdAsmFull          // the chunk is full
	simdAsmCopy          // the operation of asmBase, asmLen and asmOff is for emitCopyLits
	simdAsmRepeat        // the operation of asmBase and asmLen is for emitRepeatLits
	simdAsmEntry         // the operation of asmBase, and entry asmOff of asmLen bytes, is for emitEntryLits
)

// simdBetterTables64K holds the tables of encodeBetterBlockSIMDAsm64K. The other assembly parsers
// share the pools of the classic assembly encoders with tables of the same size.
var simdBetterTables64K sync.Pool

// simdAsmHook, when tests set it, sees each return of an assembly parser before Go acts on it.
var simdAsmHook func(e *simdEncoder, r int)

// parseAsm parses src with assembly parser k and a cleared table. It codes the chunks that the parser fills,
// and adds the operations that the parser leaves to the emitters.
func (e *simdEncoder) parseAsm(src []byte, k int) {
	switch k {
	case simdAsmFast:
		t := simdAsmTable[[32 << 10]byte](&encFastPools[0])
		clear(t[:])
		e.runAsm(src, k, t[:])
		encFastPools[0].Put(t)
	case simdAsmBlock:
		t := simdAsmTable[[128 << 10]byte](&encPools[0])
		clear(t[:])
		e.runAsm(src, k, t[:])
		encPools[0].Put(t)
	case simdAsmBetter:
		t := simdAsmTable[[576 << 10]byte](&encBetterPools[0])
		clear(t[:])
		e.runAsm(src, k, t[:])
		encBetterPools[0].Put(t)
	case simdAsmFast64K:
		t := simdAsmTable[[16 << 10]byte](&encPools[3])
		clear(t[:])
		e.runAsm(src, k, t[:])
		encPools[3].Put(t)
	case simdAsmBlock64K:
		t := simdAsmTable[[32 << 10]byte](&encFastPools[0])
		clear(t[:])
		e.runAsm(src, k, t[:])
		encFastPools[0].Put(t)
	case simdAsmBetter64K:
		t := simdAsmTable[[144 << 10]byte](&simdBetterTables64K)
		clear(t[:])
		e.runAsm(src, k, t[:])
		simdBetterTables64K.Put(t)
	}
}

// simdAsmTable returns a table from p, or a new one. A zero value of the larger tables would not fit on the stack,
// so parseAsm clears them in place.
func simdAsmTable[T any](p *sync.Pool) *T {
	if t, ok := p.Get().(*T); ok {
		return t
	}
	return new(T)
}

// runAsm runs assembly parser k on src from e.pos, with its table tab, which holds the positions before e.pos.
// With e.keys, the parsers take entries of the phrase book.
func (e *simdEncoder) runAsm(src []byte, k int, tab []byte) {
	race.ReadSlice(src)
	race.WriteSlice(tab)
	e.asmSite = 0
	var pb, pbs *phraseTab
	if e.keys != 0 {
		p := e.dict.phrases
		switch k {
		case simdAsmFast, simdAsmFast64K:
			pb = p.keyTab(8, 13)
		case simdAsmBlock:
			pb = p.keyTab(6, 15)
		case simdAsmBlock64K:
			pb = p.keyTab(6, 14)
		case simdAsmBetter:
			pb, pbs = p.keyTab(7, 17), p.keyTab(4, 14)
		case simdAsmBetter64K:
			pb, pbs = p.keyTab(7, 16), p.keyTab(4, 13)
		}
		asmPhrases(pb, pbs)
	}
	maxOff := simdBetterMaxOff(len(src) - e.pos)
	for {
		var r int
		switch k {
		case simdAsmFast:
			if pb != nil {
				r = encodeFastBlockSIMDPhrasesAsm(&e.simdStreams, src, (*[32 << 10]byte)(tab), pb.t, pb.dir, pb.buf)
			} else {
				r = encodeFastBlockSIMDAsm(&e.simdStreams, src, (*[32 << 10]byte)(tab))
			}
		case simdAsmBlock:
			if pb != nil {
				r = encodeBlockSIMDPhrasesAsm(&e.simdStreams, src, (*[128 << 10]byte)(tab), pb.t, pb.dir, pb.buf)
			} else {
				r = encodeBlockSIMDAsm(&e.simdStreams, src, (*[128 << 10]byte)(tab))
			}
		case simdAsmBetter:
			if pb != nil {
				r = encodeBetterBlockSIMDPhrasesAsm(&e.simdStreams, src, (*[576 << 10]byte)(tab), maxOff[0], maxOff[1], pb.t, pbs.t, pb.dir, pb.buf)
			} else {
				r = encodeBetterBlockSIMDAsm(&e.simdStreams, src, (*[576 << 10]byte)(tab), maxOff[0], maxOff[1])
			}
		case simdAsmFast64K:
			if pb != nil {
				r = encodeFastBlockSIMDPhrasesAsm64K(&e.simdStreams, src, (*[16 << 10]byte)(tab), pb.t, pb.dir, pb.buf)
			} else {
				r = encodeFastBlockSIMDAsm64K(&e.simdStreams, src, (*[16 << 10]byte)(tab))
			}
		case simdAsmBlock64K:
			if pb != nil {
				r = encodeBlockSIMDPhrasesAsm64K(&e.simdStreams, src, (*[32 << 10]byte)(tab), pb.t, pb.dir, pb.buf)
			} else {
				r = encodeBlockSIMDAsm64K(&e.simdStreams, src, (*[32 << 10]byte)(tab))
			}
		case simdAsmBetter64K:
			if pb != nil {
				r = encodeBetterBlockSIMDPhrasesAsm64K(&e.simdStreams, src, (*[144 << 10]byte)(tab), maxOff[0], maxOff[1], pb.t, pbs.t, pb.dir, pb.buf)
			} else {
				r = encodeBetterBlockSIMDAsm64K(&e.simdStreams, src, (*[144 << 10]byte)(tab), maxOff[0], maxOff[1])
			}
		}
		if simdAsmHook != nil {
			simdAsmHook(e, r)
		}
		switch r {
		case simdAsmFull:
			e.endChunk()
		case simdAsmCopy:
			e.emitCopyLits(src[e.pos:e.asmBase], e.asmOff, e.asmLen)
		case simdAsmRepeat:
			e.emitRepeatLits(src[e.pos:e.asmBase], e.asmLen)
		case simdAsmEntry:
			e.emitEntryLits(src[e.pos:e.asmBase], e.asmOff, e.asmLen)
		default:
			e.emitLiterals(src[e.pos:])
			return
		}
	}
}

// runAsmB runs the assembly parser of setup B of LevelFastestSIMD or LevelBalancedSIMD, k simdAsmBlock or simdAsmBetter,
// of size class c on src from e.pos, as runAsm does, with the tables t of the block, and dt and dts of the content.
// With e.keys, it takes entries of the phrase book.
func (e *simdEncoder) runAsmB(src []byte, k, c int, t, dt, dts []uint32) {
	race.ReadSlice(src)
	race.WriteSlice(t)
	race.ReadSlice(dt)
	race.ReadSlice(dts)
	e.asmSite = 0
	var pb, pbs *phraseTab
	if e.keys != 0 {
		p := e.dict.phrases
		if k == simdAsmBlock {
			cl := &dictBClasses[dictBFastestSIMD][c]
			pb = p.keyTab(cl.hash, cl.bits[0])
		} else {
			cl := &dictBClasses[dictBBalancedSIMD][c]
			pb, pbs = p.keyTab(cl.hash, cl.bits[0]), p.keyTab(4, cl.bits[1])
		}
		asmPhrases(pb, pbs)
	}
	maxOff := simdBetterMaxOff(len(src) - e.pos)
	for {
		var r int
		switch {
		case k == simdAsmBlock && pb != nil && c == 0:
			r = encodeBlockSIMDDictBPhrasesAsm1K(&e.simdStreams, src, (*[1 << 9]uint32)(t), dt, pb.t, pb.dir, pb.buf)
		case k == simdAsmBlock && pb != nil && c == 1:
			r = encodeBlockSIMDDictBPhrasesAsm4K(&e.simdStreams, src, (*[1 << 10]uint32)(t), dt, pb.t, pb.dir, pb.buf)
		case k == simdAsmBlock && pb != nil && c == 2:
			r = encodeBlockSIMDDictBPhrasesAsm16K(&e.simdStreams, src, (*[1 << 12]uint32)(t), dt, pb.t, pb.dir, pb.buf)
		case k == simdAsmBlock && pb != nil:
			r = encodeBlockSIMDDictBPhrasesAsm64K(&e.simdStreams, src, (*[1 << 13]uint32)(t), dt, pb.t, pb.dir, pb.buf)
		case k == simdAsmBlock && c == 0:
			r = encodeBlockSIMDDictBAsm1K(&e.simdStreams, src, (*[1 << 9]uint32)(t), dt)
		case k == simdAsmBlock && c == 1:
			r = encodeBlockSIMDDictBAsm4K(&e.simdStreams, src, (*[1 << 10]uint32)(t), dt)
		case k == simdAsmBlock && c == 2:
			r = encodeBlockSIMDDictBAsm16K(&e.simdStreams, src, (*[1 << 12]uint32)(t), dt)
		case k == simdAsmBlock:
			r = encodeBlockSIMDDictBAsm64K(&e.simdStreams, src, (*[1 << 13]uint32)(t), dt)
		case pb != nil && c == 0:
			r = encodeBetterBlockSIMDDictBPhrasesAsm1K(&e.simdStreams, src, (*[1<<12 + 1<<9]uint32)(t), maxOff[0], maxOff[1], dt, dts, pb.t, pbs.t, pb.dir, pb.buf)
		case pb != nil && c == 1:
			r = encodeBetterBlockSIMDDictBPhrasesAsm4K(&e.simdStreams, src, (*[1<<13 + 1<<11]uint32)(t), maxOff[0], maxOff[1], dt, dts, pb.t, pbs.t, pb.dir, pb.buf)
		case pb != nil && c == 2:
			r = encodeBetterBlockSIMDDictBPhrasesAsm16K(&e.simdStreams, src, (*[1<<15 + 1<<12]uint32)(t), maxOff[0], maxOff[1], dt, dts, pb.t, pbs.t, pb.dir, pb.buf)
		case pb != nil:
			r = encodeBetterBlockSIMDDictBPhrasesAsm64K(&e.simdStreams, src, (*[1<<16 + 1<<13]uint32)(t), maxOff[0], maxOff[1], dt, dts, pb.t, pbs.t, pb.dir, pb.buf)
		case c == 0:
			r = encodeBetterBlockSIMDDictBAsm1K(&e.simdStreams, src, (*[1<<12 + 1<<9]uint32)(t), maxOff[0], maxOff[1], dt, dts)
		case c == 1:
			r = encodeBetterBlockSIMDDictBAsm4K(&e.simdStreams, src, (*[1<<13 + 1<<11]uint32)(t), maxOff[0], maxOff[1], dt, dts)
		case c == 2:
			r = encodeBetterBlockSIMDDictBAsm16K(&e.simdStreams, src, (*[1<<15 + 1<<12]uint32)(t), maxOff[0], maxOff[1], dt, dts)
		default:
			r = encodeBetterBlockSIMDDictBAsm64K(&e.simdStreams, src, (*[1<<16 + 1<<13]uint32)(t), maxOff[0], maxOff[1], dt, dts)
		}
		if simdAsmHook != nil {
			simdAsmHook(e, r)
		}
		switch r {
		case simdAsmFull:
			e.endChunk()
		case simdAsmCopy:
			e.emitCopyLits(src[e.pos:e.asmBase], e.asmOff, e.asmLen)
		case simdAsmRepeat:
			e.emitRepeatLits(src[e.pos:e.asmBase], e.asmLen)
		case simdAsmEntry:
			e.emitEntryLits(src[e.pos:e.asmBase], e.asmOff, e.asmLen)
		default:
			e.emitLiterals(src[e.pos:])
			return
		}
	}
}

// asmPhrases tells the race detector that the assembly reads the phrase tables, and the phrase book they index.
func asmPhrases(pb, pbs *phraseTab) {
	race.ReadSlice(pb.t)
	race.ReadSlice(pb.dir[:])
	race.ReadSlice(pb.buf)
	if pbs != nil {
		race.ReadSlice(pbs.t)
	}
}

// encodeFast5 encodes the block after the content in buf at LevelSuperFast as a block of type 5, in Go,
// and reports whether it has entries.
func (d *Dict) encodeFast5(dst, buf []byte, sink *dictSink) (int, bool) {
	return d.encodeFastGo5(dst, buf, sink)
}

// encodeBlock5 encodes the block after the content in buf at LevelFastest as a block of type 5, and reports
// whether it has entries. The assembly encoders look for entries where fastKeys says: other keys take Go,
// as does a sink, which they don't report to.
func (d *Dict) encodeBlock5(dst, buf []byte, sink *dictSink) (int, bool) {
	if len(buf)-len(d.content) <= minNonLiteralBlockSize {
		return 0, false
	}
	if phraseKeys[LevelFastest+1] != fastKeys || sink != nil {
		return d.encodeBlockGo5(dst, buf, sink)
	}
	s0, r0 := len(d.content), d.repeat
	race.ReadSlice(buf)
	race.WriteSlice(dst)
	var r int
	if setup := dictSetupFor(LevelFastest, len(buf)-s0); setup != dictSetupB {
		c := dictClassA5(len(buf))
		cl := &dict5Classes[1][4+c]
		pt := d.phrases.keyTab(cl.hash, cl.bits[0])
		asmPhrases(pt, nil)
		r = d.dictRun(dictBlockAsm+c, setup, buf, s0, func(w *dictWork) int {
			switch c {
			case 0:
				return encodeBlockDictA5Asm(dst, buf, (*[131072]byte)(w.b), pt.t, pt.dir, pt.buf, s0, r0)
			case 1:
				return encodeBlockDictA5Asm2MB(dst, buf, (*[131072]byte)(w.b), pt.t, pt.dir, pt.buf, s0, r0)
			case 2:
				return encodeBlockDictA5Asm512K(dst, buf, (*[65536]byte)(w.b), pt.t, pt.dir, pt.buf, s0, r0)
			}
			return encodeBlockDictA5Asm64K(dst, buf, (*[16384]byte)(w.b), pt.t, pt.dir, pt.buf, s0, r0)
		})
	} else {
		c := dictBClassOf(len(buf) - s0)
		cl := &dict5Classes[1][c]
		dt, pt := d.dictBContent(dictBLong), d.phrases.keyTab(cl.hash, cl.bits[0])
		race.ReadSlice(dt)
		asmPhrases(pt, nil)
		r = dictBRun(dictBFastest, c, func(t []uint32) int {
			race.WriteSlice(t)
			switch c {
			case 0:
				return encodeBlockDictB5Asm1K(dst, buf, (*[1 << 9]uint32)(t), dt, pt.t, pt.dir, pt.buf, s0, r0)
			case 1:
				return encodeBlockDictB5Asm4K(dst, buf, (*[1 << 10]uint32)(t), dt, pt.t, pt.dir, pt.buf, s0, r0)
			case 2:
				return encodeBlockDictB5Asm16K(dst, buf, (*[1 << 12]uint32)(t), dt, pt.t, pt.dir, pt.buf, s0, r0)
			}
			return encodeBlockDictB5Asm64K(dst, buf, (*[1 << 13]uint32)(t), dt, pt.t, pt.dir, pt.buf, s0, r0)
		})
	}
	return r & (1<<32 - 1), r>>32 != 0
}

// encodeBetter5 encodes the block after the content in buf at LevelBalanced as a block of type 5, and reports
// whether it has entries. The assembly encoders look for entries where betterKeys says: other keys take Go,
// as does a sink, which they don't report to.
func (d *Dict) encodeBetter5(dst, buf []byte, sink *dictSink) (int, bool) {
	if len(buf)-len(d.content) <= minNonLiteralBlockSize {
		return 0, false
	}
	if phraseKeys[LevelBalanced+1] != betterKeys || sink != nil {
		return d.encodeBetterGo5(dst, buf, sink)
	}
	s0, r0 := len(d.content), d.repeat
	race.ReadSlice(buf)
	race.WriteSlice(dst)
	var r int
	if setup := dictSetupFor(LevelBalanced, len(buf)-s0); setup != dictSetupB {
		c := dictClassA5(len(buf))
		cl := &dict5Classes[2][4+c]
		pt, pts := d.phrases.keyTab(cl.hash, cl.bits[0]), d.phrases.keyTab(4, cl.bits[1])
		asmPhrases(pt, pts)
		r = d.dictRun(dictBetterAsm+c, setup, buf, s0, func(w *dictWork) int {
			switch c {
			case 0:
				return encodeBetterBlockDictA5Asm(dst, buf, (*[589824]byte)(w.b), pt.t, pts.t, pt.dir, pt.buf, s0, r0)
			case 1:
				return encodeBetterBlockDictA5Asm2MB(dst, buf, (*[589824]byte)(w.b), pt.t, pts.t, pt.dir, pt.buf, s0, r0)
			case 2:
				return encodeBetterBlockDictA5Asm512K(dst, buf, (*[294912]byte)(w.b), pt.t, pts.t, pt.dir, pt.buf, s0, r0)
			}
			return encodeBetterBlockDictA5Asm64K(dst, buf, (*[73728]byte)(w.b), pt.t, pts.t, pt.dir, pt.buf, s0, r0)
		})
	} else {
		c := dictBClassOf(len(buf) - s0)
		cl := &dict5Classes[2][c]
		dt, dts := d.dictBContent(dictBLong), d.dictBContent(dictBShort)
		pt, pts := d.phrases.keyTab(cl.hash, cl.bits[0]), d.phrases.keyTab(4, cl.bits[1])
		race.ReadSlice(dt)
		race.ReadSlice(dts)
		asmPhrases(pt, pts)
		r = dictBRun(dictBBalanced, c, func(t []uint32) int {
			race.WriteSlice(t)
			switch c {
			case 0:
				return encodeBetterBlockDictB5Asm1K(dst, buf, (*[1<<11 + 1<<8]uint32)(t), dt, dts, pt.t, pts.t, pt.dir, pt.buf, s0, r0)
			case 1:
				return encodeBetterBlockDictB5Asm4K(dst, buf, (*[1<<12 + 1<<10]uint32)(t), dt, dts, pt.t, pts.t, pt.dir, pt.buf, s0, r0)
			case 2:
				return encodeBetterBlockDictB5Asm16K(dst, buf, (*[1<<14 + 1<<11]uint32)(t), dt, dts, pt.t, pts.t, pt.dir, pt.buf, s0, r0)
			}
			return encodeBetterBlockDictB5Asm64K(dst, buf, (*[1<<15 + 1<<12]uint32)(t), dt, dts, pt.t, pts.t, pt.dir, pt.buf, s0, r0)
		})
	}
	return r & (1<<32 - 1), r>>32 != 0
}
