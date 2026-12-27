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

//go:build arm64 && !appengine && !noasm && gc && !purego && !lean

package minlz

import "github.com/minio/minlz/internal/cpu"

// simdCounts reports whether chunks are counted for the loops that check them.
func simdCounts() bool { return simdUseRun && simdBatchNEON && cpu.NEON }

func simdCountTok(c *simdChunk)  { simdCountTokNEON(c) }
func simdCountLL(c *simdChunk)   { simdCountLLNEON(c) }
func simdCountOffc(c *simdChunk) { simdCountOffcNEON(c) }
func simdCountEsc(c *simdChunk)  { simdCountEscNEON(c) }

// The simdCount functions count the streams of c in this order, each of which must be read before it is counted,
// and leave the counts in c. They count nothing if the stream is too short for the counts so far.
//
//go:noescape
func simdCountTokNEON(c *simdChunk)

//go:noescape
func simdCountLLNEON(c *simdChunk)

//go:noescape
func simdCountOffcNEON(c *simdChunk)

//go:noescape
func simdCountEscNEON(c *simdChunk)

// The simdRun loops run operations from k0 on and return where they stopped, with the stream positions in c.cut,
// or -1 if they ran none. They check that the operations fit the slices of c, lits and dst.
//
//go:noescape
func simdRunNEON(dst []byte, lits []byte, c *simdChunk, k0 int, st *[4]int) int

//go:noescape
func simdRunDeltaNEON(dst []byte, lits []byte, c *simdChunk, k0 int, st *[4]int) int

//go:noescape
func simdRunFlatNEON(dst []byte, lits []byte, c *simdChunk, k0 int, st *[4]int) int

//go:noescape
func simdRunFlatDeltaNEON(dst []byte, lits []byte, c *simdChunk, k0 int, st *[4]int) int

// simdRunChunk runs operations of c from k0 on, see simdRunNEON.
func simdRunChunk(dst, lits []byte, c *simdChunk, k0 int, st *[4]int) int {
	switch {
	case c.flat && c.delta:
		return simdRunFlatDeltaNEON(dst, lits, c, k0, st)
	case c.flat:
		return simdRunFlatNEON(dst, lits, c, k0, st)
	case c.delta:
		return simdRunDeltaNEON(dst, lits, c, k0, st)
	}
	return simdRunNEON(dst, lits, c, k0, st)
}
