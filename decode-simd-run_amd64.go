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

//go:build !appengine && !noasm && gc && !purego && !lean

package minlz

import "github.com/minio/minlz/internal/cpu"

// simdCounts reports whether chunks are counted for the loops that check them.
func simdCounts() bool { return simdUseRun && cpu.AVX2 }

func simdCountTok(c *simdChunk) {
	if cpu.AVX512 {
		simdCountTokAVX512(c)
		return
	}
	simdCountTokAVX2(c)
}

func simdCountLL(c *simdChunk) {
	if cpu.AVX512 {
		simdCountLLAVX512(c)
		return
	}
	simdCountLLAVX2(c)
}

func simdCountOffc(c *simdChunk) {
	if cpu.AVX512 {
		simdCountOffcAVX512(c)
		return
	}
	simdCountOffcAVX2(c)
}

func simdCountEsc(c *simdChunk) {
	if cpu.AVX512 {
		simdCountEscAVX512(c)
		return
	}
	simdCountEscAVX2(c)
}

// simdRunChunk runs operations of c from k0 on, see simdRunAVX2.
func simdRunChunk(dst, lits []byte, c *simdChunk, k0 int, st *[4]int) int {
	if cpu.AVX512 {
		return simdRunChunk512(dst, lits, c, k0, st)
	}
	switch {
	case c.flat && c.delta && c.cEsc == 0:
		return simdRunFlatDeltaAVX2NoEsc(dst, lits, c, k0, st)
	case c.flat && c.delta:
		return simdRunFlatDeltaAVX2(dst, lits, c, k0, st)
	case c.flat && c.cEsc == 0:
		return simdRunFlatAVX2NoEsc(dst, lits, c, k0, st)
	case c.flat:
		return simdRunFlatAVX2(dst, lits, c, k0, st)
	case c.delta && c.cEsc == 0:
		return simdRunDeltaAVX2NoEsc(dst, lits, c, k0, st)
	case c.delta:
		return simdRunDeltaAVX2(dst, lits, c, k0, st)
	case c.cEsc == 0:
		return simdRunAVX2NoEsc(dst, lits, c, k0, st)
	}
	return simdRunAVX2(dst, lits, c, k0, st)
}

// simdRunChunk512 is simdRunChunk with the AVX-512 loops.
func simdRunChunk512(dst, lits []byte, c *simdChunk, k0 int, st *[4]int) int {
	many := simdManyEsc(c)
	switch {
	case c.flat && c.delta && many:
		return simdRunFlatDeltaAVX512Esc(dst, lits, c, k0, st)
	case c.flat && c.delta && c.cEsc == 0:
		return simdRunFlatDeltaAVX512NoEsc(dst, lits, c, k0, st)
	case c.flat && c.delta:
		return simdRunFlatDeltaAVX512(dst, lits, c, k0, st)
	case c.flat && many:
		return simdRunFlatAVX512Esc(dst, lits, c, k0, st)
	case c.flat && c.cEsc == 0:
		return simdRunFlatAVX512NoEsc(dst, lits, c, k0, st)
	case c.flat:
		return simdRunFlatAVX512(dst, lits, c, k0, st)
	case c.delta && many:
		return simdRunDeltaAVX512Esc(dst, lits, c, k0, st)
	case c.delta && c.cEsc == 0:
		return simdRunDeltaAVX512NoEsc(dst, lits, c, k0, st)
	case c.delta:
		return simdRunDeltaAVX512(dst, lits, c, k0, st)
	case many:
		return simdRunAVX512Esc(dst, lits, c, k0, st)
	case c.cEsc == 0:
		return simdRunAVX512NoEsc(dst, lits, c, k0, st)
	}
	return simdRunAVX512(dst, lits, c, k0, st)
}
