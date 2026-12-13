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

//go:build (!amd64 && !arm64) || appengine || !gc || noasm || purego

package minlz

// minLZDecode writes the decoding of src to dst. It assumes that the varint-encoded
// length of the decompressed bytes has already been read, and that len(dst)
// equals that length.
//
// It returns 0 on success or a decodeErrCodeXxx error code on failure.
func minLZDecode(dst, src []byte) int {
	return minLZDecodeGo(dst, src)
}

// minLZDecodeDict decodes a block that uses a dictionary. See minLZDecodeDictGo.
func minLZDecodeDict(dst, src []byte, d0, offset int, cont []byte, ph *dictPhrases) int {
	return minLZDecodeDictGo(dst, src, d0, offset, cont, ph)
}

// simdExec runs the first n operations of c. See simdExecGo.
func simdExec(dst, lits []byte, c *simdChunk, n int, st *[4]int) {
	simdExecGo(dst, lits, c, n, st)
}

// simdExecFlat runs operations k0 to k of c, which has the no-overlap flag, from stream positions cur.
// See simdExecFlatGo.
func simdExecFlat(dst, lits []byte, c *simdChunk, k0, k int, cur [4]int, st *[4]int) {
	simdExecFlatGo(dst, lits, c, k0, k, cur, st)
}

// simdEntAsm runs no operations: simdExecEnt runs them all.
func simdEntAsm(dst, cont, lits []byte, c *simdChunk, book *dictPhrases, k, n int, cur [4]int, end int, st *[4]int) int {
	return k
}

func simdTokStatsAsm(tok []byte) (out, nLit, nRep, nEsc, n int, ok bool) { return 0, 0, 0, 0, 0, true }

func simdEntStatsAsm(tok []byte) (out, nLit, nOff, nEsc, nEnt, bits, n int, ok bool) {
	return 0, 0, 0, 0, 0, 0, 0, true
}

func simdLLStatsAsm(ll []byte) (sum, nEsc, n int, ok bool) { return 0, 0, 0, true }

func simdOffStatsAsm(offc []byte) (bits, n int, ok bool) { return 0, 0, true }
