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

//go:build (amd64 || arm64) && !appengine && !noasm && gc && !purego

package minlz

// simdUseRun selects the loops that check the room for a chunk themselves.
var simdUseRun = true

// runChecked runs all operations of c. The loop checks that they fit, and leaves those that end too close to the
// end of dst, or all if they don't fit, to simdExecExact.
//
//lean:requires c != nil && lastOk(st) && counted(c) && valid(c) && plain(c) && padded(c) && 0 < len(c.tok) && 0 < len(dst) && len(dst) <= 1<<40
//lean:requires 0 <= st[0] && st[0]+lenAll(c) <= len(dst) && 0 <= st[1] && st[1]+readAll(c)+simdPad <= len(lits)
//lean:requires (st[0] == 0 ==> dst[0] == 0) && (c.counted == 15 ==> tallied(c))
//lean:ensures len(dst) == len(old(dst)) && lastOk(st) && recut(c, old(c)) && movedAll(st, old(st), c)
func (c *simdChunk) runChecked(dst, lits []byte, st *[4]int) {
	var k0 int
	var cur [4]int
	if c.flat && st[0] < simdMaxLen {
		k0, cur = c.head(st[0], len(c.tok))
		simdExecExact(dst, lits, c, 0, k0, [4]int{}, st)
		if k0 == len(c.tok) {
			return
		}
	}
	k := simdRunChunk(dst, lits, c, k0, st)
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
