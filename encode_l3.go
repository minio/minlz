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
	"fmt"
	"math/bits"
	"sync"
)

// pools with clean hash tables for best encoding, see putBestTables.
var (
	encBestLPool sync.Pool
	encBestSPool sync.Pool
)

// Hash table bits of encodeBlockBest.
const (
	bestLTableBits = 20
	bestSTableBits = 18
)

// bestRehashMax is the largest block whose table slots putBestTables clears one by one.
// Up to here the Smallest levels gain, also on cold caches; at 1 MiB LevelUltraSIMD loses 1.5%.
const bestRehashMax = 512 << 10

// getBestTables returns clean hash tables for encodeBlockBest.
func getBestTables() (*[1 << bestLTableBits]uint64, *[1 << bestSTableBits]uint64) {
	l, ok := encBestLPool.Get().(*[1 << bestLTableBits]uint64)
	if !ok {
		l = new([1 << bestLTableBits]uint64)
	}
	s, ok := encBestSPool.Get().(*[1 << bestSTableBits]uint64)
	if !ok {
		s = new([1 << bestSTableBits]uint64)
	}
	return l, s
}

// putBestTables clears the tables that encoded src and returns them to their pools.
// The encoders only write the slots of positions in src: on small blocks zeroing those
// is much faster than clearing 10 MiB.
func putBestTables(l *[1 << bestLTableBits]uint64, s *[1 << bestSTableBits]uint64, src []byte) {
	if len(src) <= bestRehashMax {
		for i := 0; i+8 <= len(src); i++ {
			cv := load64(src, i)
			l[hash8(cv, bestLTableBits)] = 0
			s[hash4(cv, bestSTableBits)] = 0
		}
	} else {
		clear(l[:])
		clear(s[:])
	}
	encBestLPool.Put(l)
	encBestSPool.Put(s)
}

// encodeBlockBest encodes the block after the content in buf with encodeBlockBest,
// as a block of type 5 if d has a phrase book, and reports whether it has entries.
func (d *Dict) encodeBlockBest(dst, buf []byte, sink *dictSink) (m int, ents bool) {
	s0, r0 := len(d.content), d.repeat
	var ph *phraseChains
	if d.phrases != nil {
		ph = d.phrases.chainIndex()
	}
	m = d.bestRun(dictSetupFor(LevelSmallest, len(buf)-s0), buf, s0, func(l *[1 << bestLTableBits]uint64, s *[1 << bestSTableBits]uint64) (n int) {
		n, ents = encodeBlockBest(dst, buf, l, s, s0, r0, ph, sink)
		return n
	})
	return m, ents
}

// bestRun calls enc with tables of encodeBlockBest that hold the content before s0 in buf, as setup says,
// and returns its result.
func (d *Dict) bestRun(setup int, buf []byte, s0 int, enc func(l *[1 << bestLTableBits]uint64, s *[1 << bestSTableBits]uint64) int) int {
	if setup == dictSetupF {
		return d.dictRun(dictBest, setup, buf, s0, func(w *dictWork) int {
			return enc((*[1 << bestLTableBits]uint64)(w.u64[0]), (*[1 << bestSTableBits]uint64)(w.u64[1]))
		})
	}
	// The clean tables of the level hold 10 MiB, which putBestTables cleans after the block, content included.
	l, s := getBestTables()
	d.dictPrepare(dictBest, setup, &dictWork{u64: [2][]uint64{l[:], s[:]}}, true, buf, s0)
	defer putBestTables(l, s, buf)
	return enc(l, s)
}

// encodeBlockBest encodes a non-empty src to a guaranteed-large-enough dst. It
// assumes that the varint-encoded length of the decompressed bytes has already
// been written.
//
// It encodes src[s0:] after the content of a dictionary, src[:s0], starting with repeat offset r0.
// The tables hold positions of the content; nil tables take clean ones, for s0 = 0.
// With the index ph of a phrase book, it encodes a block of type 5, and reports whether it has entries.
// sink, if set, gets its entries and copies.
//
// It also assumes that:
//
//	len(dst) >= MaxEncodedLen(len(src)) &&
//	minNonLiteralBlockSize <= len(src) && len(src) <= maxBlockSize
//
// It is the Go-only encoder of LevelSmallest: unlike the levels below it, it has no
// assembly mirror in _generate/gen.go.
func encodeBlockBest(dst, src []byte, lTable *[1 << bestLTableBits]uint64, sTable *[1 << bestSTableBits]uint64, s0, r0 int, ph *phraseChains, sink *dictSink) (d int, ents bool) {
	// Initialize the hash tables.
	const (
		// Long hash matches.
		lTableBits = bestLTableBits

		// Short hash matches.
		sTableBits = bestSTableBits

		inputMargin = 8 + 2

		debug = debugEncode
	)

	// sLimit is when to stop looking for offset/length copies. The inputMargin
	// lets us use a fast path for emitLiteral in the main loop, while we are
	// looking for copies.
	sLimit := len(src) - inputMargin
	if len(src)-s0 < minNonLiteralBlockSize {
		return 0, false
	}

	if lTable == nil {
		lTable, sTable = getBestTables()
		defer putBestTables(lTable, sTable, src)
	}

	// Bail if we can't compress to at least this.
	dstLimit := len(src) - s0 - 5

	// nextEmit is where in src the next emitLiteral should start from.
	nextEmit := s0

	// Without a dictionary the encoded form must start with a literal, as there are no previous
	// bytes to copy, so we start looking for hash matches at s == 1.
	s := max(s0, 1)
	repeat := r0
	cv := load64(src, s)

	const lowbitMask = 0xffffffff
	getCur := func(x uint64) int {
		return int(x & lowbitMask)
	}
	getPrev := func(x uint64) int {
		return int(x >> 32)
	}
	const maxSkip = 64

	type match struct {
		offset  int
		s       int
		length  int
		score   int
		rep     bool
		nextrep bool
		// ent is the number + 1 of an entry of the phrase book, which is the match, or 0.
		ent int
	}
	var best match
	t5 := ph != nil

	// extend updates best with the match at offset, whose first n bytes the caller has checked.
	// The checks are left to the inlined callers, since they reject most candidates.
	// A match has too many fields to be kept in registers, so it is built from locals.
	extend := func(offset, s, n int, rep bool) {
		if debug && s == offset {
			panic(offset)
		}
		mOffset, mS, end := offset, s, offset+n
		s += n

		for s < len(src) {
			if len(src)-s < 8 {
				if src[s] == src[end] {
					end++
					s++
					continue
				}
				break
			}
			if diff := load64(src, s) ^ load64(src, end); diff != 0 {
				end += bits.TrailingZeros64(diff) >> 3
				break
			}
			s += 8
			end += 8
		}
		// Extend back...
		for mS > nextEmit && mOffset > 0 {
			if src[mOffset-1] != src[mS-1] {
				break
			}
			mS--
			mOffset--
		}
		length := end - mOffset

		// Matches that are longer forward are penalized since we must emit it as a literal.
		ll := mS - nextEmit
		// Bigger score is better.
		// -mS indicates the base cost.
		score := length - emitLiteralSizeN(ll) - mS
		if rep {
			score -= emitRepeatSize(length)
			if t5 && uint(length-26) < 4 {
				score--
			}
		} else {
			dist := mS - mOffset
			if ll > 0 && dist > 1024 {
				// Check for fused discount
				if ll <= maxCopy2Lits && dist < 65536+63 && length <= copy2LitMaxLen {
					// 1-4 Literals can be embedded in copy2 without cost.
					score++
				} else if ll <= maxCopy3Lits {
					// 0-3 Literals can be embedded in copy3 without cost.
					score++
				}
			}
			score -= emitCopySize(dist, length)
			if score <= -mS {
				// Eliminate if no savings, we might find a better one.
				return
			}
		}
		nextrep := false
		if mS+length < sLimit {
			const checkoff = 1
			nextrep = load32(src, mS+length+checkoff) == load32(src, mOffset+length+checkoff)
		}

		if best.length != 0 {
			if best.score != score {
				if best.score > score {
					return
				}
			} else if best.s != mS {
				// Pick whichever starts the earliest,
				// we can probably find a match right away
				if best.s < mS {
					return
				}
			} else if best.nextrep != nextrep {
				// If one is a good repeat candidate, pick it.
				if best.nextrep {
					return
				}
			} else if best.offset > mOffset {
				// Pick the smallest distance offset.
				return
			}
		}
		// By field, since a match literal is built in a temporary and copied.
		best.offset, best.s, best.length, best.score, best.rep, best.nextrep, best.ent = mOffset, mS, length, score, rep, nextrep, 0
	}
	matchAt := func(offset, s int, first uint32) {
		// Don't retest if we have the same offset.
		if s > offset && s-offset < maxCopy3Offset && (best.length == 0 || best.s-best.offset != s-offset) && load32(src, offset) == first {
			extend(offset, s, 4, false)
		}
	}
	matchAtRepeat := func(offset, s int, first uint32) {
		// 2 gives close to no improvement,
		// since it may just give 'literal -> len 2 repeat -> literal' section.
		// which eats up the gains in overhead.
		// 3 gives pretty consistent improvement
		const checkbytes = 3
		const mask = 1<<(8*checkbytes) - 1
		// Don't retest if we already have a repeat
		if !best.rep && load32(src, offset)&mask == first&mask {
			extend(offset, s, checkbytes, true)
		}
	}
	// entAt makes the entry of the phrase book at p the best match, if it scores better: the longest one of the lowest
	// number in its chain, or a shorter one that costs less. An entry starts at p and doesn't extend back.
	entAt := func(p int) {
		cv, ll := load64(src, p), p-nextEmit
		least := p + entryCost(ll, 0)
		ch := ph.chain(cv)
		for i := range ch {
			e := &ch[i]
			idx, n := int(e.idx), int(e.n)
			// The chain goes on with entries of n bytes or fewer.
			if best.length != 0 && n-least <= best.score {
				return
			}
			if p+n > len(src) || !e.starts(cv) || n > 8 && !phraseEq(src, p, ph.buf, int(e.off), n) {
				continue
			}
			if score := n - p - entryCost(ll, idx); score > -p && (best.length == 0 || score > best.score) {
				best.offset, best.s, best.length, best.score, best.rep, best.nextrep, best.ent = p, p, n, score, false, false, idx+1
			}
		}
	}

	if debugEncode {
		fmt.Println("encodeBlockBest: Starting encode")
	}
	for {
		best = match{}
		for {
			// Next src position to check
			nextS := (s-nextEmit)>>8 + 1
			if nextS > maxSkip {
				nextS = s + maxSkip
			} else {
				nextS += s
			}
			if nextS > sLimit {
				goto emitRemainder
			}
			hashL := hash8(cv, lTableBits)
			hashS := hash4(cv, sTableBits)
			candidateL := lTable[hashL]
			candidateS := sTable[hashS]

			matchAt(getCur(candidateL), s, uint32(cv))
			matchAt(getPrev(candidateL), s, uint32(cv))
			matchAt(getCur(candidateS), s, uint32(cv))
			matchAt(getPrev(candidateS), s, uint32(cv))
			{
				matchAtRepeat(s-repeat, s, uint32(cv))
				matchAtRepeat(s-repeat+1, s+1, uint32(cv>>8))
				if t5 {
					if s == 1 && s0 == 0 {
						// Copies start at 1, but an entry can start a block without content.
						entAt(0)
					}
					entAt(s)
				}

				if best.length > 0 {
					if t5 {
						entAt(s + 1)
						entAt(s + 2)
					}
					hashS := hash4(cv>>8, sTableBits)
					// s+1
					nextShort := sTable[hashS]
					sFwd := s + 1
					cv := load64(src, sFwd)
					hashL := hash8(cv, lTableBits)
					nextLong := lTable[hashL]
					matchAt(getCur(nextShort), sFwd, uint32(cv))
					matchAt(getPrev(nextShort), sFwd, uint32(cv))
					matchAt(getCur(nextLong), sFwd, uint32(cv))
					matchAt(getPrev(nextLong), sFwd, uint32(cv))

					// s+2
					if true {
						sFwd++
						cv = load64(src, sFwd)
						hashL := hash8(cv, lTableBits)
						nextLong = lTable[hashL]

						// Repeat at + 2
						matchAtRepeat(sFwd-repeat, sFwd, uint32(cv))
						if true {
							hashS := hash4(cv, sTableBits)
							nextShort = sTable[hashS]
							matchAt(getCur(nextShort), sFwd, uint32(cv))
							matchAt(getPrev(nextShort), sFwd, uint32(cv))
						}
						matchAt(getCur(nextLong), sFwd, uint32(cv))
						matchAt(getPrev(nextLong), sFwd, uint32(cv))
					}

					// Search for a match at best match end, see if that is better.
					// Allow some bytes at the beginning to mismatch.
					// Sweet spot is around 1-2 bytes, but depends on input.
					// The skipped bytes are tested in Extend backwards,
					// and still picked up as part of the match if they do.
					const skipBeginning = 2
					const skipEnd = 1
					if sAt := best.s + best.length - skipEnd; sAt < sLimit {

						sBack := best.s + skipBeginning - skipEnd
						backL := best.length - skipBeginning
						// Load initial values
						cv = load64(src, sBack)

						// Grab candidates...
						next := lTable[hash8(load64(src, sAt), lTableBits)]

						if checkAt := getCur(next) - backL; checkAt > 0 {
							matchAt(checkAt, sBack, uint32(cv))
						}
						if checkAt := getPrev(next) - backL; checkAt > 0 {
							matchAt(checkAt, sBack, uint32(cv))
						}
						// Quite small gain, but generally a benefit on very compressible material.
						if true {
							next = sTable[hash4(load64(src, sAt), sTableBits)]
							if checkAt := getCur(next) - backL; checkAt > 0 {
								matchAt(checkAt, sBack, uint32(cv))
							}
							if checkAt := getPrev(next) - backL; checkAt > 0 {
								matchAt(checkAt, sBack, uint32(cv))
							}
						}
					}
				}
			}

			// Update table
			lTable[hashL] = uint64(s) | candidateL<<32
			sTable[hashS] = uint64(s) | candidateS<<32

			if best.length > 0 {
				break
			}

			cv = load64(src, nextS)
			s = nextS
		}
		startIdx := s + 1
		s = best.s

		if debug && best.ent == 0 && best.offset >= s {
			panic(fmt.Errorf("t %d >= s %d", best.offset, s))
		}
		// Bail if we exceed the maximum size.
		if d+(s-nextEmit) > dstLimit {
			return 0, false
		}

		base := s
		offset := s - best.offset
		s += best.length
		// Bail if the match is equal or worse to the encoding.
		if !best.rep && best.ent == 0 && best.length <= 4 {
			if offset > 65535 ||
				// Output will almost always be the same, and decoding will be slightly slower.
				// We might find a better match before end of these 4 bytes.
				(offset > maxCopy1Offset && offset <= maxCopy2Offset && base-nextEmit > maxCopy2Lits) {
				s = startIdx + 1
				if s >= sLimit {
					goto emitRemainder
				}
				cv = load64(src, s)
				continue
			}
		}
		// The size check above leaves out the literal header and the operation, up to 11 bytes,
		// and the asm emitters store 1 byte past what they return.
		// When they could end past dst, emit to a scratch buffer, and keep the emission only if it fits.
		var full []byte
		fullD := d
		if len(dst)-d < base-nextEmit+16 {
			full, dst, d = dst, make([]byte, base-nextEmit+16), 0
		}
		if debug && nextEmit != base {
			fmt.Println("EMIT", base-nextEmit, "literals. base-after:", base)
		}

		if best.ent > 0 {
			d += emitEntry(dst[d:], src[nextEmit:base], best.ent-1)
			ents = true
			sink.entry(best.ent - 1)
		} else if best.rep {
			if debug {
				fmt.Println("REPEAT, length", best.length, "offset:", offset, "s-after:", s, "best:", best)
			}
			d += emitLiteral(dst[d:], src[nextEmit:base])
			// same as `d := emitCopy(dst[d:], repeat, s-base)` but skips storing offset.
			// One past the repeats of 1 byte costs a byte more: 30 bytes, or 26 in type 5.
			// Might as well try to find a match for the last byte.
			if best.length == 30 && !t5 || best.length == 26 && t5 {
				best.length--
				s--
			}
			if t5 {
				d += emitRepeatT5(dst[d:], best.length)
			} else {
				d += emitRepeat(dst[d:], best.length)
			}
		} else {
			lits := src[nextEmit:base]
			if debug {
				fmt.Println("COPY, length", best.length, "offset:", offset, "s-after:", s, "best:", best, "lits:", len(lits))
			}
			if len(lits) > 0 {
				if offset <= maxCopy2Offset {
					// 1-2 byte offsets
					if len(lits) > maxCopy2Lits || offset < 64 || (offset <= 1024 && best.length > copy2LitMaxLen) {
						d += emitLiteral(dst[d:], lits)
						if best.length > 18 && best.length <= 64 && offset >= 64 {
							// Size is equal.
							// Prefer Copy2, since it decodes faster
							d += encodeCopy2(dst[d:], offset, best.length)
						} else {
							if best.length == 19 {
								best.length--
								s--
							}
							d += emitCopy(dst[d:], offset, best.length)
						}
					} else {
						if best.length > 11 {
							// We are emitting remaining as a separate repeat.
							// We might as well do a search for a better match.
							d += emitCopyLits2(dst[d:], lits, offset, 11)
							s = best.s + 11
						} else {
							d += emitCopyLits2(dst[d:], lits, offset, best.length)
						}
					}
				} else {
					// 3 byte offset
					if best.length == 65 {
						best.length--
						s--
					}
					if len(lits) > maxCopy3Lits {
						d += emitLiteral(dst[d:], lits)
						d += emitCopy(dst[d:], offset, best.length)
					} else {
						d += emitCopyLits3(dst[d:], lits, offset, best.length)
					}
				}
			} else {
				if best.length > 18 {
					if offset <= maxCopy2Offset {
						if best.length <= 64 && offset >= 64 {
							// Size is equal.
							// Prefer Copy2, since it decodes faster
							d += encodeCopy2(dst[d:], offset, best.length)
						} else {
							if offset <= maxCopy1Offset {
								if best.length == 19 {
									best.length--
									s--
								}
							} else if best.length == 65 {
								best.length--
								s--
							}
							d += emitCopy(dst[d:], offset, best.length)
						}
					} else {
						// 3 byte offset
						if best.length == 65 {
							best.length--
							s--
						}
						d += emitCopy(dst[d:], offset, best.length)
					}
				} else {
					d += emitCopy(dst[d:], offset, best.length)
				}
			}
		}
		if full != nil {
			if fullD+d > len(full) {
				return 0, false
			}
			copy(full[fullD:], dst[:d])
			dst, d = full, fullD+d
		}
		// Entries don't change the repeat offset.
		if best.ent == 0 {
			sink.copy(base-s0, s-base, offset, best.rep)
			repeat = offset
		}

		nextEmit = s
		if s >= sLimit {
			goto emitRemainder
		}

		if d > dstLimit {
			// Do we have space for more, if not bail.
			return 0, false
		}
		// Fill tables...
		for i := startIdx; i < s; i++ {
			cv0 := load64(src, i)
			long0 := hash8(cv0, lTableBits)
			short0 := hash4(cv0, sTableBits)
			lTable[long0] = uint64(i) | lTable[long0]<<32
			sTable[short0] = uint64(i) | sTable[short0]<<32
		}
		cv = load64(src, s)
	}

emitRemainder:
	if nextEmit < len(src) {
		// Bail if we exceed the maximum size.
		litLen := len(src) - nextEmit
		if d+litLen+emitLiteralSizeN(litLen) > dstLimit {
			if debug && nextEmit != s {
				fmt.Println("emitting would exceed dstLimit. Not compressing")
			}
			return 0, false
		}
		if debug && nextEmit != s {
			fmt.Println("emitted ", len(src)-nextEmit, "literals")
		}
		d += emitLiteral(dst[d:], src[nextEmit:])
	}
	return d, ents
}

// noPhrases and withPhrases select the instances of simdParseBest, by their lengths, which are constant in each.
type (
	noPhrases   [0]byte
	withPhrases [1]byte
)

// encodeBlockBest parses src with simdParseBest, in an instance without the code for entries if e has no phrase book.
// That code is in the loop over every position, and behind a check it still slows blocks without a phrase book,
// by 2-4% on arm64.
func (e *simdEncoder) encodeBlockBest(src []byte, lTable *[1 << bestLTableBits]uint64, sTable *[1 << bestSTableBits]uint64) {
	if e.chains != nil {
		simdParseBest[withPhrases](e, src, lTable, sTable)
	} else {
		simdParseBest[noPhrases](e, src, lTable, sTable)
	}
}

// simdParseBest parses src like the function encodeBlockBest, without its size and offset limits,
// scoring matches by their estimated size in a SIMD block.
// A block after the content of a dictionary starts at e.pos, and the tables hold the content; nil takes clean tables.
// With withPhrases, it also takes entries of the phrase book e.chains.
func simdParseBest[P noPhrases | withPhrases](e *simdEncoder, src []byte, lTable *[1 << bestLTableBits]uint64, sTable *[1 << bestSTableBits]uint64) {
	const (
		// Long hash matches.
		lTableBits = bestLTableBits

		// Short hash matches.
		sTableBits = bestSTableBits

		inputMargin = 8 + 2

		// Estimated sizes in 1/16 bits.
		escapeBits = 6 * 16
	)
	tokenBits, symbolBits, llBits := 4*16, 7*16, 0
	block := src[e.pos:]
	// Up to 2 KB the operation streams are stored at 8 bits a value, and a match that splits a literal run
	// adds a literal length. Slightly lower costs than that measure best.
	if len(block) <= 2<<10 {
		tokenBits, symbolBits, llBits = 7*16, 8*16, 6*16
	}
	tokenBits += 16 * simdOpCost[e.opts.opCost]
	// Literals cost the mean code length of the block, which fits the data better than a fixed cost.
	litBits := 8 * 16
	if n := e.litBits(block); n+simdBlockBits+e.tableBits() < 8*len(block) {
		litBits = 16 * n / len(block)
	}

	sLimit := len(src) - inputMargin
	if lTable == nil {
		lTable, sTable = getBestTables()
		defer putBestTables(lTable, sTable, src)
	}

	nextEmit, s, repeat := e.pos, max(e.pos, 1), e.rep
	cv := load64(src, s)

	const lowbitMask = 0xffffffff
	getCur := func(x uint64) int {
		return int(x & lowbitMask)
	}
	getPrev := func(x uint64) int {
		return int(x >> 32)
	}
	const maxSkip = 64

	type match struct {
		offset  int
		s       int
		length  int
		score   int
		rep     bool
		nextrep bool
		// ent is the number + 1 of an entry of the phrase book, which is the match, or 0.
		ent int
	}
	var best match
	ph := e.chains
	var phrases P
	// limited is set if an option limits the matches. extend runs for most positions, so without options it only
	// checks this, and reads the limits from e: as locals, the closure would load them all on every call.
	limited := e.backRef != backRefLimits[0] || e.minMatch != 0 || e.minNear || e.maxOp != simdMaxLong

	// extend updates best with the match at offset, whose first n bytes the caller has checked.
	// The checks are left to the inlined callers, since they reject most candidates.
	// A match has too many fields to be kept in registers, so it is built from locals.
	extend := func(offset, s, n int, rep bool) {
		if limited && s-offset > e.backRef {
			return
		}
		mOffset, mS, end := offset, s, offset+n
		s += n
		for s < len(src) {
			if len(src)-s < 8 {
				if src[s] == src[end] {
					end++
					s++
					continue
				}
				break
			}
			if diff := load64(src, s) ^ load64(src, end); diff != 0 {
				end += bits.TrailingZeros64(diff) >> 3
				break
			}
			s += 8
			end += 8
		}
		for mS > nextEmit && mOffset > 0 {
			if src[mOffset-1] != src[mS-1] {
				break
			}
			mS--
			mOffset--
		}
		length := end - mOffset
		if limited && (length < e.minMatch && (!rep || length < e.minRep) || e.minNear && !rep && simdTooShort(length, mS-mOffset)) {
			return
		}

		// Bigger score is better.
		// -litBits*mS is the base cost of the literals before the match.
		score := litBits*(length-mS) - tokenBits
		// Splits (EncoderSplitLong) are priced as escapes: pricing their operations made blocks larger, but no faster.
		if lits := mS - nextEmit; lits > simdMaxLen {
			score -= escapeBits
			if limited && e.maxOp < simdMaxLong {
				// longLits adds operations of maxOp literals (EncoderMaxLength).
				score -= (tokenBits + llBits + escapeBits) * ((lits - 1) / e.maxOp)
			}
		}
		if mS > nextEmit {
			score -= llBits
		}
		dist := mS - mOffset
		if !rep {
			score -= symbolBits + 16*max(bits.Len(uint(dist))-4, 0)
		}
		switch {
		case simdSplitCost && e.noOverlap && dist < length && dist < simdMaxLen:
			// emitLong splits the match in pieces of the offset, which doubles while more than a piece is left.
			for o, c := dist, dist; c < length && o < simdMaxLen; c += o {
				if length-c > o {
					o *= 2
					score -= symbolBits
				}
				score -= tokenBits
			}
		case dist < simdMaxLen:
			score -= tokenBits * ((length - 1) / simdMaxLen)
		case length > simdMaxLen:
			score -= escapeBits
			if limited && e.maxOp < simdMaxLong {
				// emitLong splits it into operations of maxOp (EncoderMaxLength).
				score -= (tokenBits + escapeBits) * ((length - 1) / e.maxOp)
			}
		}
		if !rep && score <= -litBits*mS {
			// Eliminate if no savings, we might find a better one.
			return
		}
		nextrep := false
		if mS+length < sLimit {
			const checkoff = 1
			nextrep = load32(src, mS+length+checkoff) == load32(src, mOffset+length+checkoff)
		}

		if best.length != 0 {
			if best.score != score {
				if best.score > score {
					return
				}
			} else if best.s != mS {
				// Pick whichever starts the earliest,
				// we can probably find a match right away
				if best.s < mS {
					return
				}
			} else if best.nextrep != nextrep {
				// If one is a good repeat candidate, pick it.
				if best.nextrep {
					return
				}
			} else if best.offset > mOffset {
				// Pick the smallest distance offset.
				return
			}
		}
		// By field, since a match literal is built in a temporary and copied.
		best.offset, best.s, best.length, best.score, best.rep, best.nextrep, best.ent = mOffset, mS, length, score, rep, nextrep, 0
	}
	matchAt := func(offset, s int, first uint32) {
		// Don't retest if we have the same offset.
		if s > offset && (best.length == 0 || best.s-best.offset != s-offset) && load32(src, offset) == first {
			extend(offset, s, 4, false)
		}
	}
	// entAt makes the entry of the phrase book at p the best match, if it scores better: the longest one of the lowest
	// number in its chain, or a shorter one that costs less. An entry costs a token and the raw bits of its number,
	// and doesn't extend back.
	entAt := func(p int) {
		cv, base := load64(src, p), -litBits*p-tokenBits
		if lits := p - nextEmit; lits > simdMaxLen {
			base -= escapeBits
			if limited && e.maxOp < simdMaxLong {
				base -= (tokenBits + llBits + escapeBits) * ((lits - 1) / e.maxOp)
			}
		}
		if p > nextEmit {
			base -= llBits
		}
		ch := ph.chain(cv)
		for i := range ch {
			e := &ch[i]
			idx, n := int(e.idx), int(e.n)
			// The chain goes on with entries of n bytes or fewer.
			if best.length != 0 && base+litBits*n <= best.score {
				return
			}
			if p+n > len(src) || !e.starts(cv) || n > 8 && !phraseEq(src, p, ph.buf, int(e.off), n) {
				continue
			}
			if score := base + litBits*n - 16*(bits.Len(uint(idx+1))-1); score > -litBits*p && (best.length == 0 || score > best.score) {
				best.offset, best.s, best.length, best.score, best.rep, best.nextrep, best.ent = p, p, n, score, false, false, idx+1
			}
		}
	}
	matchAtRepeat := func(offset, s int, first uint32) {
		// 2 gives close to no improvement,
		// since it may just give 'literal -> len 2 repeat -> literal' section.
		// which eats up the gains in overhead.
		// 3 gives pretty consistent improvement
		const checkbytes = 3
		const mask = 1<<(8*checkbytes) - 1
		// Don't retest if we already have a repeat
		if !best.rep && s > offset && load32(src, offset)&mask == first&mask {
			extend(offset, s, checkbytes, true)
		}
	}

	for {
		best = match{}
		for {
			nextS := (s-nextEmit)>>8 + 1
			if nextS > maxSkip {
				nextS = s + maxSkip
			} else {
				nextS += s
			}
			if nextS > sLimit {
				goto emitRemainder
			}
			hashL := hash8(cv, lTableBits)
			hashS := hash4(cv, sTableBits)
			candidateL := lTable[hashL]
			candidateS := sTable[hashS]

			matchAt(getCur(candidateL), s, uint32(cv))
			matchAt(getPrev(candidateL), s, uint32(cv))
			matchAt(getCur(candidateS), s, uint32(cv))
			matchAt(getPrev(candidateS), s, uint32(cv))
			matchAtRepeat(s-repeat, s, uint32(cv))
			matchAtRepeat(s-repeat+1, s+1, uint32(cv>>8))
			if len(phrases) != 0 {
				entAt(s)
			}

			if best.length > 0 {
				if len(phrases) != 0 {
					entAt(s + 1)
					entAt(s + 2)
				}
				hashS := hash4(cv>>8, sTableBits)
				nextShort := sTable[hashS]
				sFwd := s + 1
				cv := load64(src, sFwd)
				hashL := hash8(cv, lTableBits)
				nextLong := lTable[hashL]
				matchAt(getCur(nextShort), sFwd, uint32(cv))
				matchAt(getPrev(nextShort), sFwd, uint32(cv))
				matchAt(getCur(nextLong), sFwd, uint32(cv))
				matchAt(getPrev(nextLong), sFwd, uint32(cv))

				sFwd++
				cv = load64(src, sFwd)
				hashL = hash8(cv, lTableBits)
				nextLong = lTable[hashL]

				matchAtRepeat(sFwd-repeat, sFwd, uint32(cv))
				hashS = hash4(cv, sTableBits)
				nextShort = sTable[hashS]
				matchAt(getCur(nextShort), sFwd, uint32(cv))
				matchAt(getPrev(nextShort), sFwd, uint32(cv))
				matchAt(getCur(nextLong), sFwd, uint32(cv))
				matchAt(getPrev(nextLong), sFwd, uint32(cv))

				// Search for a match at best match end, see if that is better.
				// Allow some bytes at the beginning to mismatch.
				// Sweet spot is around 1-2 bytes, but depends on input.
				// The skipped bytes are tested in Extend backwards,
				// and still picked up as part of the match if they do.
				const skipBeginning = 2
				const skipEnd = 1
				if sAt := best.s + best.length - skipEnd; sAt < sLimit {
					sBack := best.s + skipBeginning - skipEnd
					backL := best.length - skipBeginning
					cv = load64(src, sBack)

					next := lTable[hash8(load64(src, sAt), lTableBits)]

					if checkAt := getCur(next) - backL; checkAt > 0 {
						matchAt(checkAt, sBack, uint32(cv))
					}
					if checkAt := getPrev(next) - backL; checkAt > 0 {
						matchAt(checkAt, sBack, uint32(cv))
					}
					// Quite small gain, but generally a benefit on very compressible material.
					next = sTable[hash4(load64(src, sAt), sTableBits)]
					if checkAt := getCur(next) - backL; checkAt > 0 {
						matchAt(checkAt, sBack, uint32(cv))
					}
					if checkAt := getPrev(next) - backL; checkAt > 0 {
						matchAt(checkAt, sBack, uint32(cv))
					}
				}
			}

			lTable[hashL] = uint64(s) | candidateL<<32
			sTable[hashS] = uint64(s) | candidateS<<32

			if best.length > 0 {
				break
			}

			cv = load64(src, nextS)
			s = nextS
		}
		if len(phrases) != 0 && best.ent == 0 && !best.rep {
			// The score favors one long match over entries that cover its bytes in more operations that cost less.
			// Take the first of those entries if they do: bytes past the match gain, and bytes short of it cost literals.
			mCost := tokenBits + symbolBits + 16*max(bits.Len(uint(best.s-best.offset))-4, 0)
			if best.length > simdMaxLen {
				mCost += escapeBits
			}
			// Each entry adds cost, and the last ends at most dictMaxEntry-1 bytes past the match,
			// so entries that cost this much can't win.
			lose := mCost + litBits*(dictMaxEntry-1)
			end, p, cost, first, firstLen := best.s+best.length, best.s, 0, -1, 0
			for p < end && p < sLimit && cost < lose {
				idx, n := ph.longest(src, p)
				if n == 0 {
					break
				}
				if first < 0 {
					first, firstLen = idx, n
				}
				cost += tokenBits + 16*(bits.Len(uint(idx+1))-1)
				p += n
			}
			if first >= 0 {
				cost -= litBits * (p - end)
				if p < end {
					cost += llBits
				}
				if cost < mCost {
					best.offset, best.length, best.ent = best.s, firstLen, first+1
				}
			}
		}
		startIdx := s + 1
		s = best.s
		base := s
		offset := s - best.offset
		s += best.length
		n := best.length
		if offset < simdMaxLen && n > 2*simdMaxLen {
			n = simdMaxLen
		}
		rep := best.rep
		if e.opts.nearAlign && best.ent == 0 {
			offset, rep = e.align.choose(src, nextEmit, base, offset, n, rep)
		}
		switch {
		case best.ent > 0:
			e.emitEntryLits(src[nextEmit:base], best.ent-1, n)
		case rep:
			e.emitRepeatLits(src[nextEmit:base], n)
		default:
			e.emitCopyLits(src[nextEmit:base], offset, n)
		}
		if e.opts.nearAlign && best.ent == 0 {
			e.align.add(base, n, offset)
		}
		if n < best.length {
			// Matches over 32 bytes need an offset of at least 32. A multiple of a shorter period is one,
			// so the rest takes operations of up to 288 bytes instead of 32.
			offset *= (simdMaxLen + offset - 1) / offset
			e.emitCopy(offset, best.length-n)
			if e.opts.nearAlign {
				e.align.add(base+n, best.length-n, offset)
			}
		}
		repeat = e.rep

		nextEmit = s
		if s >= sLimit {
			goto emitRemainder
		}
		for i := startIdx; i < s; i++ {
			cv0 := load64(src, i)
			long0 := hash8(cv0, lTableBits)
			short0 := hash4(cv0, sTableBits)
			lTable[long0] = uint64(i) | lTable[long0]<<32
			sTable[short0] = uint64(i) | sTable[short0]<<32
		}
		cv = load64(src, s)
	}

emitRemainder:
	if nextEmit < len(src) {
		e.emitLiterals(src[nextEmit:])
	}
}

// emitCopySize returns the size to encode the offset+length
//
// It assumes that:
//
//	1 <= offset && offset <= math.MaxUint32
//	4 <= length && length <= 1 << 24
func emitCopySize(offset, length int) int {
	if offset > 65536+63 {
		// 3 Byte offset + Variable length (base length 4).
		length -= 64 // Base is free. We can add 64 for free.
		if length <= 0 {
			return 4
		}
		return 4 + (bits.Len(uint(length))+7)/8
	}

	// Offset no more than 2 bytes.
	if offset <= 1024 {
		if length <= 18 {
			// Emit up to 18 bytes with short offset.
			return 2
		}
		if length < 18+256 {
			return 3
		}
		// Worst case we have to emit a repeat for the rest
		return 2 + emitRepeatSize(length-18)
	}
	// 2 byte offset + Variable length (base length 4).
	return emitCopy2Size(length)
}

// emitRepeatSize returns the number of bytes required to encode a repeat.
// Length must be at least 1 and < 1<<24
func emitRepeatSize(length int) int {
	if length <= 0 {
		return 0
	}

	if length <= 29 {
		return 1
	}
	length -= 29
	if length <= 256 {
		return 2
	}
	if length <= 65536 {
		return 3
	}
	return 4
}

// emitCopy2Size returns the number of bytes required to encode a copy2.
// Length must be less than 1<<24
func emitCopy2Size(length int) int {
	length -= 4

	if length <= 60 {
		// Length inside tag.
		return 3
	}
	length -= 60
	if length < 256 {
		// Length in 1 byte.
		return 4
	}
	if length < 65536 {
		// Length in 2 bytes.
		return 5
	}
	// Length in 3 bytes.
	return 6
}
