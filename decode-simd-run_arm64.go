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

//go:build arm64 && !appengine && !noasm && gc && !purego

package minlz

import "github.com/minio/minlz/internal/cpu"

// simdUseRun selects the batched loops that check the room for a chunk themselves.
var simdUseRun = true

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

// runChecked runs all operations of c. The loop checks that they fit, and leaves those that end too close to the
// end of dst, or all if they don't fit, to simdExecExact.
func (c *simdChunk) runChecked(dst, lits []byte, st *[4]int) {
	var k0, k int
	var cur [4]int
	if c.flat && st[0] < simdMaxLen {
		k0, cur = c.head(st[0], len(c.tok))
		simdExecExact(dst, lits, c, 0, k0, [4]int{}, st)
		if k0 == len(c.tok) {
			return
		}
	}
	switch {
	case c.flat && c.delta:
		k = simdRunFlatDeltaNEON(dst, lits, c, k0, st)
	case c.flat:
		k = simdRunFlatNEON(dst, lits, c, k0, st)
	case c.delta:
		k = simdRunDeltaNEON(dst, lits, c, k0, st)
	default:
		k = simdRunNEON(dst, lits, c, k0, st)
	}
	if k == len(c.tok) {
		return
	}
	if k < 0 {
		k = k0
	} else {
		cur = c.cut
	}
	simdExecExact(dst, lits, c, k, len(c.tok), cur, st)
}
