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

package minlz

import (
	"fmt"
	"math"
	"math/bits"
	"slices"
	"sync"
)

// The ultra levels parse like zstd's btultra2 (zstd_opt.c): a binary tree finds the matches at a position,
// and a forward dynamic program over segments of up to ultraOptNum bytes picks the cheapest path through them.
// Classic blocks have exact byte costs. SIMD blocks are priced by adaptive statistics of their streams.

const (
	ultraOptNum   = 4096
	ultraMaxPrice = 1 << 30
	// ultraByte is the price of a byte: prices are in 1/256 bits.
	ultraByte = 8 << 8
	// ultraCompares is the depth of a tree search. 32 is 3-5% faster for 0.2% larger output.
	ultraCompares = 64
	// ultraSufficient commits a longer match at once. The DP only prices matches up to this length.
	ultraSufficient = 256
	// ultraRescale is the input after which the SIMD statistics are scaled down, so prices follow the data.
	ultraRescale = 1 << 18
	// ultraStoredMax is the largest SIMD block that prices its operations as stored streams.
	ultraStoredMax = 2 << 10
	// ultraTwoPassMax is the largest SIMD block that is parsed twice, to find the streams that are stored.
	ultraTwoPassMax = 16 << 10
	// ultraAllStored has the bits of the operation streams, simdTok to simdEsc.
	ultraAllStored = 1<<simdTok | 1<<simdLL | 1<<simdOffc | 1<<simdEsc
	// ultraWin3 is the window of new SIMD offsets of 3 bytes: farther, the offset costs about as much as the literals.
	ultraWin3      = 64 << 10
	ultraHash3Bits = 17
	// ultraOpCost is the decode cost of a SIMD operation, in 1/256 bits on top of zstd's 51. Without it,
	// short matches and 1-byte repeats that each save a fraction of a bit add operations that slow decoding.
	ultraOpCost = 512 - 51
	// Samples of ultraSampleSize bytes, one per ultraSampleDiv*ultraSampleSize bytes of a SIMD block of more than
	// ultraSampled bytes, decide whether it takes short matches, see ultraSampleShort.
	ultraSampleSize = 64 << 10
	ultraSampleDiv  = 16
	ultraSampled    = 1 << 20
	// Blocks of up to ultraFallbackAll bytes always try ultraFallback, see ultraTryFallback.
	ultraFallbackAll = 1 << 20
)

type ultraMatch struct{ off, len int }

// ultraSeq is ll literals, then a match of ml bytes at off. int32 halves the memory of a block's sequences.
type ultraSeq struct{ ll, off, ml int32 }

// ultraOpt is the cheapest path found to a position: a match of mlen bytes at off, then litlen literals.
// rep is the repeat offset after it.
type ultraOpt struct{ price, off, mlen, litlen, rep int32 }

// ultraStats is zstd's optState_t for the SIMD streams: frequencies, and prices in 1/256 bits.
// The tokens have the values of blocks of type 4. Entry tokens keep a count of 0 until the block takes them,
// so a block without entries prices as one of type 2.
type ultraStats struct {
	lit                                   [256]uint32
	tok                                   [simdEntToks]uint32
	ll                                    [34]uint32
	off                                   [176]uint32
	esc                                   [256]uint32
	litSum, tokSum, llSum, offSum, escSum uint32
	// stored has a bit for each operation stream that is stored, at 8 bits a value, by its simdTok to simdEsc.
	stored uint8
	// A price is the base of its stream less the weight of its value: the weights of the sums and the counts,
	// or ultraByte and 0 in a stored stream. update keeps the weights, so a sequence doesn't weigh every value again.
	litW                        [256]int32
	tokW                        [simdEntToks]int32
	llW                         [34]int32
	offW                        [176]int32
	escW                        [256]int32
	litB, tokB, llB, offB, escB int32
	// maxOp is the ultraParser's, so update counts the operations as the emitters write them with EncoderMaxLength.
	maxOp int
}

type ultraParser struct {
	simd   bool
	minRep int
	// short adds new offsets of 3 bytes, found by hash3, and prices each operation ultraOpCost more.
	short  bool
	opCost int
	src    []byte
	// parseSIMD parses src[s0:], after the content of a dictionary, from the repeat offset r0.
	s0, r0 int

	// The tree: hash heads, and two children per position, as positions+1 so 0 is none.
	// Position p has the children bt[2*(p&btMask)] and bt[2*(p&btMask)+1], so maxOff must not exceed btMask.
	hashBits uint
	hash, bt []uint32
	btMask   int
	next     int
	maxOff   int
	// limit is the largest offset getAll returns (EncoderLimitBackRef). The tree keeps maxOff, which a dictionary's snapshot sizes.
	// relax prices no match below minMatch, or minRepOpt at the repeat offset, nor those of simdTooShort with minNear
	// (EncoderMinMatch).
	limit, minMatch, minRepOpt int
	minNear                    bool
	// maxOp is the longest operation with EncoderMaxLength, or 0. Splits (EncoderSplitLong) are priced as escapes:
	// pricing their operations made blocks larger, but no faster.
	maxOp int
	// snap, if set, is the tree of the content of a dictionary, which parse copies instead of inserting the content.
	// With restore, parse borrows its heads from the pool of snap instead of copying them (see ultraSnap.lend).
	snap    *ultraSnap
	restore bool
	// ph, if set, is the index of a phrase book, whose entries a classic block of type 5 or a SIMD block of type 4 copies.
	ph *phraseChains
	es []ultraEnt
	// hash3 has the last position+1 of each hash of 3 bytes, of the positions before next3.
	hash3     []uint32
	hash3Bits uint
	next3     int

	opt  [ultraOptNum + 16]ultraOpt
	ms   []ultraMatch
	seqs []ultraSeq
	tmp  []ultraSeq
	st   ultraStats
}

var ultraPool sync.Pool

func getUltra() *ultraParser {
	if u, _ := ultraPool.Get().(*ultraParser); u != nil {
		return u
	}
	return new(ultraParser)
}

// putUltra returns u to the pool, without keeping the input alive.
func putUltra(u *ultraParser) {
	u.src, u.snap, u.ph, u.restore = nil, nil, nil, false
	ultraPool.Put(u)
}

// encodeBlockUltra encodes src like encodeBlockBest, and shares its assumptions.
func encodeBlockUltra(dst, src []byte) int {
	n, _ := ultraClassic(dst, src, nil, nil)
	return n
}

// encodeBlockUltra encodes the block after the content in buf with encodeBlockUltra,
// as a block of type 5 if d has a phrase book, and reports whether it has entries. sink, if set, gets its entries.
func (d *Dict) encodeBlockUltra(dst, buf []byte, sink *dictSink) (int, bool) {
	return ultraClassic(dst, buf, d, sink)
}

// ultraClassic encodes src, or with a dictionary d the block after its content in src.
// With a phrase book, it encodes a block of type 5, and reports whether it has entries.
func ultraClassic(dst, src []byte, d *Dict, sink *dictSink) (int, bool) {
	u := getUltra()
	defer putUltra(u)
	// Offsets are below len(src), which sizes the tree.
	u.simd, u.minRep, u.maxOff = false, 3, min(len(src)-1, maxCopy3Offset)
	u.short, u.opCost, u.limit, u.minMatch, u.minRepOpt, u.maxOp, u.minNear = false, 0, math.MaxInt, 0, 0, 0, false
	s0, r0 := 0, 1
	if d != nil {
		s0, r0 = len(d.content), d.repeat
		u.snap, u.restore = d.ultraSnap(LevelUltra, src)
		if d.phrases != nil {
			u.ph = d.phrases.chainIndex()
		}
	}
	return ultraEmitClassic(dst, src, u.parse(src, s0, r0), s0, r0, u.ph != nil, sink)
}

// ultraSnap is the tree of the content of a dictionary as parse inserts it, with heads of some bits.
type ultraSnap struct {
	once     sync.Once
	hash, bt []uint32
	next     int
	// heads pools *[]uint32, copies of hash.
	heads sync.Pool
}

// ultraSnap returns the tree of the content for a block after it in buf at level, or nil with setup C,
// which inserts the content into the tree for each block. The last 3 positions of the content hash bytes of
// the block, so each block inserts them.
// It also reports whether the block borrows the heads instead of copying them: with setup F, when restoring the heads
// of its positions costs less than copying all, which a block of n positions does up to about 1/64 of the heads.
func (d *Dict) ultraSnap(level int, buf []byte) (*ultraSnap, bool) {
	n := len(buf) - len(d.content)
	setup := dictSetupFor(level, n)
	if setup == dictSetupC {
		return nil, false
	}
	hashBits := ultraHashBits(len(buf))
	s := &d.encoder().ultra[hashBits]
	s.once.Do(func() {
		n := len(d.content)
		u := &ultraParser{src: d.content, hashBits: hashBits, maxOff: n, btMask: 1<<bits.Len(uint(n)) - 1}
		u.hash, u.bt = make([]uint32, 1<<hashBits), make([]uint32, 2*(u.btMask+1))
		for u.next < n-3 {
			u.next += u.insert(u.next, n)
		}
		s.hash, s.bt, s.next = u.hash, u.bt[:2*u.next], u.next
	})
	return s, setup == dictSetupF && n <= 1<<hashBits>>6
}

// lend makes u work in a copy of the heads of s from its pool, and returns the heads of u in a holder for give.
// The nodes of the tree are still copied: a block rewrites the children of the nodes it passes.
func (s *ultraSnap) lend(u *ultraParser) *[]uint32 {
	h, _ := s.heads.Get().(*[]uint32)
	if h == nil {
		h = new([]uint32)
		*h = slices.Clone(s.hash)
	}
	u.hash, *h = *h, u.hash
	return h
}

// give restores the heads that u worked in to those of s at the positions from the end of s up to end,
// the only ones it inserted, and returns them to the pool, giving u its own heads back from h.
func (s *ultraSnap) give(u *ultraParser, h *[]uint32, end int) {
	for p := s.next; p < end; p++ {
		x := u.h4(p)
		u.hash[x] = s.hash[x]
	}
	u.hash, *h = *h, u.hash
	s.heads.Put(h)
}

// ultraHashBits returns the bits of the tree heads for a block of n bytes.
// The tree sorts the positions of a hash by their bytes, so collisions hardly matter:
// 2^20 heads for 8 MiB matches 2^22 within 0.001%, and is faster.
func ultraHashBits(n int) uint {
	return uint(min(20, max(12, bits.Len(uint(n-1)))))
}

// encodeBlockUltra parses src for LevelUltraSIMD.
// Both ultra levels are Go-only: unlike the levels below them, they have no
// assembly mirror in _generate/gen.go.
func (e *simdEncoder) encodeBlockUltra(src []byte) {
	u := getUltra()
	defer putUltra(u)
	u.s0, u.r0, u.ph = e.pos, e.rep, e.chains
	if e.pos > 0 {
		u.snap, u.restore = e.dict.ultraSnap(LevelUltraSIMD, src)
	}
	ultraEmitSIMD(e, src, u.parseSIMD(src, !e.ultraLong, e.opts))
}

// parseSIMD returns the sequences of src for a SIMD block. With short, the parse also takes repeats of 1 byte
// and new offsets of 3, which pay on binary data: a byte at the repeat offset or 3 nearby bytes cost less than
// their literals. Each operation then costs ultraOpCost more, so only those that save more than that are taken.
// The options o set the cost of an operation, the largest offset and the shortest match.
func (u *ultraParser) parseSIMD(src []byte, short bool, o encodeOpts) []ultraSeq {
	u.simd, u.minRep, u.maxOff = true, 2, len(src)-1
	u.limit, u.minMatch = backRefLimits[o.backRef], simdMinMatch[o.minMatch]
	u.minRepOpt, u.maxOp, u.minNear = max(0, u.minMatch-simdMinRepLess), 0, o.minMatch == 1
	if o.maxLen != 0 {
		u.maxOp = simdMaxOps[o.maxLen]
	}
	u.st.maxOp = u.maxOp
	u.short, u.opCost = short, simdOpCost[o.opCost]<<8
	if short {
		u.minRep, u.opCost = 1, ultraOpCost+u.opCost
	}
	u.st.init(src[u.s0:])
	if n := len(src) - u.s0; n > ultraStoredMax && n <= ultraTwoPassMax {
		// Streams of few values are stored, which the statistics don't know. A first parse finds them,
		// and its statistics start the second, as zstd's first block.
		first := u.st
		u.parse(src, u.s0, u.r0)
		u.st.stored = ultraStoredStreams(&u.st, &first)
		u.st.rescale()
	}
	return u.parse(src, u.s0, u.r0)
}

var ultraBufs sync.Pool

// ultraSampleShort reports whether samples spread over src encode no larger with short matches than without.
// Short matches help on binary data and can cost a little on text; deciding by samples gets about what
// encoding the whole block both ways gets, for an eighth of the extra time.
// Smaller samples decide worse: 16KB made some text 0.3% larger.
func (e *simdEncoder) ultraSampleShort(src []byte) bool {
	bp, _ := ultraBufs.Get().(*[]byte)
	if bp == nil {
		bp = new([]byte)
	}
	defer ultraBufs.Put(bp)
	size, k := ultraSampleSize, max(1, len(src)/(ultraSampleDiv*ultraSampleSize))
	// As Encode gives encodeBlockSIMD.
	n := size + 1
	if cap(*bp) < n {
		*bp = make([]byte, n)
	}
	b := (*bp)[:n:n]
	var sizes [2]int
	for i := range k {
		// Centered in k equal parts of the block.
		at := (2*i+1)*len(src)/(2*k) - size/2
		s := src[at : at+size]
		for k, long := range []bool{false, true} {
			e.out = b[:0]
			e.ultraLong = long
			e.parse(s, LevelUltraSIMD)
			m := e.finish()
			if m == 0 {
				m = len(s)
			}
			sizes[k] += m
		}
	}
	return sizes[0] <= sizes[1]
}

// ultraTryFallback reports whether ultraFallback can make the n bytes LevelUltraSIMD made of src smaller.
// On blocks of more than ultraFallbackAll bytes, Smallest's parse only won where Ultra's output was above 9/10 of
// the order-0 entropy of src (few symbols without long matches) or below 1/32 of src (very repetitive data),
// and running it everywhere cost 6-8% of the time. On smaller blocks it wins on more kinds of data.
func (e *simdEncoder) ultraTryFallback(src []byte, n int) bool {
	if n == 0 || len(src) <= ultraFallbackAll || n < len(src)/32 {
		return true
	}
	e.histogram(src, 256)
	// The order-0 entropy in 1/256 bits, in integers: float math may fuse into FMA on some platforms and flip the decision.
	h0 := int64(len(src)) * int64(simdLog2(uint64(len(src))))
	for _, c := range e.hist {
		if c > 1 {
			h0 -= int64(c) * int64(simdLog2(c))
		}
	}
	// 8n > 0.9·h0/256
	return 80*256*int64(n) > 9*h0
}

// ultraFallback encodes src with the parse of LevelSmallestSIMD and the freeTables of LevelUltraSIMD,
// and moves it to dst when it is smaller than the n bytes there.
// On data of few symbols without long matches, such as hex or DNA, the adaptive prices can settle on many short
// matches: at the prices they make, each is cheaper than its literals, but fewer matches would cost less in total.
func (e *simdEncoder) ultraFallback(dst, src []byte, n int) int {
	bp, _ := ultraBufs.Get().(*[]byte)
	if bp == nil {
		bp = new([]byte)
	}
	defer ultraBufs.Put(bp)
	if cap(*bp) < len(dst) {
		*bp = make([]byte, len(dst))
	}
	// The encoder checks the capacity, which must be that of dst.
	b := (*bp)[:len(dst):len(dst)]
	e.out = b[:0]
	// A sink keeps what the parse that the block takes did.
	sink := e.sink
	if sink != nil {
		e.sink = &dictSink{content: sink.content, tables: sink.tables}
	}
	e.parse(src, LevelSmallestSIMD)
	m := e.finish()
	won := m > 0 && (n == 0 || m < n)
	if sink != nil {
		if won {
			sink.ents, sink.streams = append(sink.ents[:0], e.sink.ents...), append(sink.streams[:0], e.sink.streams...)
			sink.spans = append(sink.spans[:0], e.sink.spans...)
		}
		e.sink = sink
	}
	if won {
		return copy(dst, b[:m])
	}
	return n
}

// ultraCount returns how many bytes match at src[a:] and src[b:], b < a, not counting past end.
func ultraCount(src []byte, a, b, end int) int {
	n := 0
	for a+n+8 <= end {
		if d := load64(src, a+n) ^ load64(src, b+n); d != 0 {
			return n + bits.TrailingZeros64(d)>>3
		}
		n += 8
	}
	for a+n < end && src[a+n] == src[b+n] {
		n++
	}
	return n
}

func (u *ultraParser) h4(p int) uint32 { return (load32(u.src, p) * 2654435761) >> (32 - u.hashBits) }

func (u *ultraParser) h3(p int) uint32 {
	return ((load32(u.src, p) << 8) * 506832829) >> (32 - u.hash3Bits)
}

// find3 adds the positions before cur to hash3, and returns the last of them with the 3 bytes at cur, or -1.
func (u *ultraParser) find3(cur int) int {
	for ; u.next3 < cur; u.next3++ {
		u.hash3[u.h3(u.next3)] = uint32(u.next3 + 1)
	}
	return int(u.hash3[u.h3(cur)]) - 1
}

// insert is ZSTD_insertBt1. It returns how many positions to advance.
func (u *ultraParser) insert(cur, end int) int {
	src, bt, mask := u.src, u.bt, u.btMask
	h := u.h4(cur)
	mi := int(u.hash[h]) - 1
	u.hash[h] = uint32(cur + 1)
	low := max(0, cur-u.maxOff)
	sp, lp := 2*(cur&mask), 2*(cur&mask)+1
	cs, cl := 0, 0
	best, endIdx := 8, cur+9
	for n := ultraCompares; n > 0 && mi >= low; n-- {
		ml := min(cs, cl)
		ml += ultraCount(src, cur+ml, mi+ml, end)
		if ml > best {
			best = ml
			if ml > endIdx-mi {
				endIdx = mi + ml
			}
		}
		if cur+ml == end {
			break
		}
		if src[mi+ml] < src[cur+ml] {
			bt[sp] = uint32(mi + 1)
			cs = ml
			sp = 2*(mi&mask) + 1
			mi = int(bt[sp]) - 1
		} else {
			bt[lp] = uint32(mi + 1)
			cl = ml
			lp = 2 * (mi & mask)
			mi = int(bt[lp]) - 1
		}
	}
	bt[sp], bt[lp] = 0, 0
	skip := 0
	if best > 384 {
		skip = min(192, best-384)
	}
	return max(skip, endIdx-(cur+8))
}

// getAll is ZSTD_btGetAllMatches with one repeat offset, rep, or none if 0.
// It returns matches of increasing length; each has the smallest offset found for its length.
func (u *ultraParser) getAll(cur, end, rep int) []ultraMatch {
	out := u.ms[:0]
	if cur < u.next {
		return out
	}
	for u.next < cur {
		u.next += u.insert(u.next, end)
	}
	u.next = cur
	src, bt, mask := u.src, u.bt, u.btMask
	best := 3
	if rep > 0 && rep <= min(cur, u.limit) {
		if l := ultraCount(src, cur, cur-rep, end); l >= u.minRep {
			out = append(out, ultraMatch{rep, l})
			best = max(best, l)
			if l > ultraSufficient || cur+l == end {
				u.ms = out
				return out
			}
		}
	}
	if u.short && (len(out) == 0 || out[0].len < 3) {
		// The last 3 bytes like these, as zstd's hash3; the tree then only adds longer matches.
		if mi := u.find3(cur); mi >= 0 && cur-mi <= min(ultraWin3, u.limit) {
			if l := ultraCount(src, cur, mi, end); l >= 3 {
				out = append(out, ultraMatch{cur - mi, l})
				best = max(best, l)
				// The tree stops at the end only for longer matches.
				if l > ultraSufficient || cur+l == end {
					u.ms = out
					return out
				}
			}
		}
	}
	low := max(0, cur-min(u.maxOff, u.limit))
	h := u.h4(cur)
	mi := int(u.hash[h]) - 1
	u.hash[h] = uint32(cur + 1)
	sp, lp := 2*(cur&mask), 2*(cur&mask)+1
	cs, cl := 0, 0
	endIdx := cur + 9
	for n := ultraCompares; n > 0 && mi >= low; n-- {
		ml := min(cs, cl)
		ml += ultraCount(src, cur+ml, mi+ml, end)
		if ml > best {
			if ml > endIdx-mi {
				endIdx = mi + ml
			}
			best = ml
			out = append(out, ultraMatch{cur - mi, ml})
			if ml > ultraOptNum || cur+ml == end {
				break
			}
		}
		if src[mi+ml] < src[cur+ml] {
			bt[sp] = uint32(mi + 1)
			cs = ml
			sp = 2*(mi&mask) + 1
			mi = int(bt[sp]) - 1
		} else {
			bt[lp] = uint32(mi + 1)
			cl = ml
			lp = 2 * (mi & mask)
			mi = int(bt[lp]) - 1
		}
	}
	bt[sp], bt[lp] = 0, 0
	u.next = endIdx - 8
	u.ms = out
	return out
}

// ultraEnt is an entry of the phrase book that matches at a position.
type ultraEnt struct{ idx, len int32 }

// entAll returns the entries of the phrase book that match at cur and end by end: of each length the one of the
// lowest number, which costs least, longest first.
func (u *ultraParser) entAll(cur, end int) []ultraEnt {
	out, c := u.es[:0], u.ph
	cv, last := load64(u.src, cur), 0
	ch := c.chain(cv)
	for i := range ch {
		e := &ch[i]
		n := int(e.n)
		if n == last || cur+n > end || !e.starts(cv) || n > 8 && !phraseEq(u.src, cur, c.buf, int(e.off), n) {
			continue
		}
		out = append(out, ultraEnt{int32(e.idx), int32(n)})
		last = n
	}
	u.es = out
	return out
}

// ultraW is zstd's WEIGHT with fractional bits: about 256*log2(x+1).
func ultraW(x uint32) int32 {
	s := x + 1
	h := bits.Len32(s) - 1
	return int32(h*256) + int32((s<<8)>>h)
}

func ultraSum(t []uint32) (n uint32) {
	for _, v := range t {
		n += v
	}
	return n
}

// init starts the statistics of the block src, as the first block of ZSTD_rescaleFreqs.
func (s *ultraStats) init(src []byte) {
	var h [256]uint32
	for _, b := range src {
		h[b]++
	}
	for i, c := range h {
		s.lit[i] = c>>8 + min(c, 1)
	}
	for i := range s.tok {
		s.tok[i] = uint32(min(max(136-i, 0), 1))
	}
	for i := range s.ll {
		s.ll[i] = min(uint32(i), 1)
	}
	for i := range s.off {
		s.off[i] = min(uint32(i), 1)
	}
	for i := range s.esc {
		s.esc[i] = 1
	}
	s.litSum, s.tokSum, s.llSum = ultraSum(s.lit[:]), ultraSum(s.tok[:]), ultraSum(s.ll[:])
	s.offSum, s.escSum = ultraSum(s.off[:]), ultraSum(s.esc[:])
	s.stored = 0
	if len(src) <= ultraStoredMax {
		s.stored = ultraAllStored
	}
	s.weigh()
}

// weigh sets the weights of all counts, after init and rescale.
func (s *ultraStats) weigh() {
	for i, v := range s.lit {
		s.litW[i] = ultraW(v)
	}
	for i, v := range s.tok {
		s.tokW[i] = s.weight(simdTok, v)
	}
	for i, v := range s.ll {
		s.llW[i] = s.weight(simdLL, v)
	}
	for i, v := range s.off {
		s.offW[i] = s.weight(simdOffc, v)
	}
	for i, v := range s.esc {
		s.escW[i] = s.weight(simdEsc, v)
	}
}

// weight returns the weight of a count of v in operation stream k.
func (s *ultraStats) weight(k int, v uint32) int32 {
	if s.stored>>k&1 != 0 {
		return 0
	}
	return ultraW(v)
}

// setPrices is ZSTD_setBasePrices: it sets the bases.
func (s *ultraStats) setPrices() {
	base := func(k int, sum uint32) int32 {
		if s.stored>>k&1 != 0 {
			return ultraByte
		}
		return ultraW(sum)
	}
	s.litB = ultraW(s.litSum)
	s.tokB, s.llB = base(simdTok, s.tokSum), base(simdLL, s.llSum)
	s.offB, s.escB = base(simdOffc, s.offSum), base(simdEsc, s.escSum)
}

// litPrice returns the price of literal b, which is at least 1 bit.
func (s *ultraStats) litPrice(b byte) int {
	return int(s.litB - min(s.litW[b], s.litB-256))
}

// ultraStoredStreams returns the stored bits of the operation streams whose values from first to cur put stores:
// those without a table that codes them smaller, with freeTables.
func ultraStoredStreams(cur, first *ultraStats) (stored uint8) {
	var h [256]uint64
	var t simdTable
	for k, f := range [...][2][]uint32{{cur.tok[:], first.tok[:]}, {cur.ll[:], first.ll[:]}, {cur.off[:], first.off[:]}, {cur.esc[:], first.esc[:]}} {
		clear(h[:])
		n := 0
		for i, v := range f[0] {
			h[i] = uint64(v - f[1][i])
			n += int(h[i])
		}
		coded := false
		if n > simdBlockBits/7 {
			syms := len(f[0])
			if k == simdTok && !slices.ContainsFunc(h[136:simdEntToks], func(c uint64) bool { return c > 0 }) {
				// Without entries, the tables of type 2 (see simdEncoder.put).
				syms = 136
			}
			t.setCode(&h, syms)
			c, ok := t.cost(&h, syms)
			coded = ok && c+8*t.n+simdBlockBits < 8*n
			if !coded {
				t.setClass(k, &h, syms)
				c, ok = t.cost(&h, syms)
				coded = ok && c+8*t.n+simdBlockBits < 8*n
			}
		}
		if !coded {
			stored |= 1 << k
		}
	}
	return stored
}

// rescale is ZSTD_scaleStats. Every value gets a count of at least 1, as there, but for the tokens of fill 0:
// only entry tokens have a count of 0, which they keep.
func (s *ultraStats) rescale() {
	sc := func(t []uint32, logTarget uint, fill uint32) uint32 {
		if f := ultraSum(t) >> logTarget; f > 1 {
			sh := bits.Len32(f) - 1
			for i, v := range t {
				t[i] = v>>sh + min(v|fill, 1)
			}
		}
		return ultraSum(t)
	}
	s.litSum = sc(s.lit[:], 12, 1)
	s.tokSum = sc(s.tok[:], 11, 0)
	s.llSum = sc(s.ll[:], 11, 1)
	s.offSum = sc(s.off[:], 11, 1)
	s.escSum = sc(s.esc[:], 11, 1)
	s.weigh()
}

// update adds a committed sequence to the statistics, as ultraEmitSIMD emits it.
func (s *ultraStats) update(src []byte, q ultraSeq, rep int) {
	off, ml := int(q.off), int(q.ml)
	for _, b := range src {
		s.lit[b] += 2
		s.litW[b] = ultraW(s.lit[b])
	}
	s.litSum += 2 * uint32(len(src))
	t := 0
	if ll := int(q.ll); ll > 0 {
		t = 2
		// As longLits.
		maxOp := s.maxOpOr()
		for ll > maxOp {
			s.addTok(3)
			s.addLL(simdMaxLen + 1)
			s.addEsc(maxOp - simdMaxLen - 1)
			ll -= maxOp
		}
		if ll > simdMaxLen {
			s.addLL(simdMaxLen + 1)
			s.addEsc(ll - simdMaxLen - 1)
		} else {
			s.addLL(ll)
		}
	}
	if off < 0 {
		// Entry -off-1, whose number has bits.Len(-off)-1 raw bits.
		s.addTok((simdEntCode+bits.Len(uint(-off))-1)<<2 | t)
		return
	}
	if off == rep {
		t |= 1
	} else {
		s.addOff(off)
	}
	if off < simdMaxLen && ml > simdMaxLen {
		s.addTok(simdMaxLen<<2 | t)
		if ml -= simdMaxLen; ml > simdMaxLen {
			s.addOff(ultraRepAfter(off, ml+simdMaxLen))
			t = 0
		} else {
			t = 1
		}
	}
	for {
		// As emitLong.
		n := min(ml, s.maxOpOr())
		if n > simdMaxLen {
			s.addTok((simdMaxLen+1)<<2 | t)
			s.addEsc(n - simdMaxLen - 1)
		} else {
			s.addTok(n<<2 | t)
		}
		if ml -= n; ml == 0 {
			return
		}
		t = 1
	}
}

// maxOpOr returns the longest operation: maxOp, or simdMaxLong without EncoderMaxLength (0, also in parsers that
// tests set up without parseSIMD).
func (s *ultraStats) maxOpOr() int {
	if s.maxOp == 0 {
		return simdMaxLong
	}
	return s.maxOp
}

func (s *ultraStats) addTok(v int) { s.tok[v]++; s.tokSum++; s.tokW[v] = s.weight(simdTok, s.tok[v]) }
func (s *ultraStats) addLL(v int)  { s.ll[v]++; s.llSum++; s.llW[v] = s.weight(simdLL, s.ll[v]) }
func (s *ultraStats) addEsc(v int) { s.esc[v]++; s.escSum++; s.escW[v] = s.weight(simdEsc, s.esc[v]) }
func (s *ultraStats) addOff(off int) {
	sym, _ := ultraOffSym(off)
	s.off[sym]++
	s.offSum++
	s.offW[sym] = s.weight(simdOffc, s.off[sym])
}

// ultraOffSym returns the offset symbol of off and its count of raw bits.
func ultraOffSym(off int) (sym, raw int) {
	b := bits.Len(uint(off)|8) - 4
	return 8*b + off>>b, b
}

// ultraRepAfter returns the repeat offset after a SIMD match: a long match with a short period continues at a multiple.
func ultraRepAfter(off, ml int) int {
	if off < simdMaxLen && ml > 2*simdMaxLen {
		return off * ((simdMaxLen + off - 1) / off)
	}
	return off
}

// ultraHdr returns the size of the header of n literals, or of a repeat of n bytes, in a classic block.
func ultraHdr(n int) int {
	switch {
	case n == 0:
		return 0
	case n <= 29:
		return 1
	case n <= 285:
		return 2
	case n <= 65565:
		return 3
	}
	return 4
}

func ultraCopy2Size(ml int) int {
	switch {
	case ml <= 64:
		return 3
	case ml <= 319:
		return 4
	case ml <= 65599:
		return 5
	}
	return 6
}

// ultraClassicCopy returns the size of the cheapest copy in a classic block,
// less the literal header that a fused copy absorbs.
func ultraClassicCopy(off, ml, litlen int) int {
	best := 1 << 20
	if off <= maxCopy1Offset {
		switch {
		case ml <= 18:
			best = 2
		case ml <= 273:
			best = 3
		default:
			best = 2 + ultraHdr(ml-18)
		}
	}
	if off >= minCopy2Offset && off <= maxCopy2Offset {
		s := ultraCopy2Size(ml)
		if litlen >= 1 && litlen <= maxCopy2Lits && ml <= copy2LitMaxLen {
			s--
		}
		best = min(best, s)
	}
	if off >= minCopy3Offset {
		s := ultraCopy2Size(ml) + 1
		if litlen >= 1 && litlen <= maxCopy3Lits {
			s--
		}
		best = min(best, s)
	}
	return best
}

// llPrice prices the literal lengths of a run of ll literals.
func (u *ultraParser) llPrice(ll int) int {
	if !u.simd {
		return ultraHdr(ll) * ultraByte
	}
	if ll == 0 {
		return 0
	}
	st := &u.st
	if u.maxOp != 0 && ll > simdMaxLen {
		return u.llPartsPrice(ll)
	}
	p := 0
	if ll > simdMaxLong {
		// emitCopyLits adds operations of simdMaxLong literals.
		ops := (ll - 1) / simdMaxLong
		p = ops * int(st.tokB-st.tokW[3]+st.llB-st.llW[simdMaxLen+1]+st.escB-st.escW[255])
		ll -= ops * simdMaxLong
	}
	if ll > simdMaxLen {
		return p + int(st.llB-st.llW[simdMaxLen+1]+st.escB-st.escW[ll-simdMaxLen-1])
	}
	return p + int(st.llB-st.llW[ll])
}

// llPartsPrice is llPrice with EncoderMaxLength: as longLits, operations of maxOp literals while the rest doesn't fit
// one operation.
func (u *ultraParser) llPartsPrice(ll int) int {
	st := &u.st
	maxOp := u.st.maxOpOr()
	ops := (ll - 1) / maxOp
	p := ops * int(st.tokB-st.tokW[3]+st.llB-st.llW[simdMaxLen+1]+st.escB-st.escW[maxOp-simdMaxLen-1])
	ll -= ops * maxOp
	if ll > simdMaxLen {
		return p + int(st.llB-st.llW[simdMaxLen+1]+st.escB-st.escW[ll-simdMaxLen-1])
	}
	return p + int(st.llB-st.llW[ll])
}

// partsPrice prices a match of ml bytes at an offset from 32, from p0 and the token bits t, as emitLong takes it with
// EncoderMaxLength: in operations of up to maxOp, those after the first at the repeat offset.
func (u *ultraParser) partsPrice(p0, t, ml int) int {
	st := &u.st
	price := p0
	for ml > 0 {
		n := min(ml, st.maxOpOr())
		if n > simdMaxLen {
			price += int(st.tokB - st.tokW[(simdMaxLen+1)<<2|t] + st.escB - st.escW[n-simdMaxLen-1])
		} else {
			price += int(st.tokB - st.tokW[n<<2|t])
		}
		ml -= n
		if ml > 0 {
			t = 1
			price += u.opCost
		}
	}
	return price
}

func (u *ultraParser) litPrice(pos int) int {
	if !u.simd {
		return ultraByte
	}
	return u.st.litPrice(u.src[pos])
}

func (u *ultraParser) offPrice(off int) int {
	s, raw := ultraOffSym(off)
	return int(u.st.offB-u.st.offW[s]) + raw*256
}

// relaxSIMD prices the matches ms, at most ultraSufficient long, from opt[cur], where r0 is the repeat offset
// that was searched, and keeps the cheaper path at the positions they reach. It returns the new last position.
func (u *ultraParser) relaxSIMD(cur, lastPos int, ms []ultraMatch, r0 int) int {
	opt := &u.opt
	st := opt[cur]
	rep, litlen := int(st.rep), int(st.litlen)
	tokW, escW := &u.st.tokW, &u.st.escW
	tokB, escB := int(u.st.tokB), int(u.st.escB)
	minRep, minNew, opCost := u.minRep, 4, u.opCost
	if u.short {
		minNew = 3
	}
	// The offset and the token bits are the same for every length. zstd adds 51 to an operation,
	// for fewer of them, and short parses ultraOpCost. The constants of a match have the bases of the streams that
	// its lengths take a value of.
	base, t0 := int(st.price)+51+opCost+tokB, 0
	if litlen > 0 {
		t0 = 2
	}
	prev := 0
	for _, m := range ms {
		off := m.off
		start, t, p0 := minNew, t0, base
		if off == r0 {
			start = minRep
		}
		if off == rep {
			t |= 1
			start = max(start, u.minRepOpt)
			if litlen == 0 {
				// As repFor: a match at the repeat offset without literals takes at least 4 bytes.
				start = max(start, 4)
			}
		} else {
			p0 += u.offPrice(off)
			mm := u.minMatch
			if u.minNear {
				mm = 5
				if off > simdNearOff {
					mm = 6
				}
			}
			start = max(start, mm)
		}
		start = max(start, prev+1)
		prev = m.len
		// A match over 32 bytes needs an offset of at least 32: 32 bytes, then a repeat,
		// or the rest at a multiple of the offset.
		pEsc, p32, p64, repLong := p0-int(tokW[(simdMaxLen+1)<<2|t])+escB, 0, 0, off
		if off < simdMaxLen {
			repLong = ultraRepAfter(off, 3*simdMaxLen)
			p32 = p0 - int(tokW[simdMaxLen<<2|t]) + opCost + tokB
			p64 = p32 + u.offPrice(repLong) - int(tokW[(simdMaxLen+1)<<2]) + escB
		}
		for ml := m.len; ml >= start; ml-- {
			price, r := 0, off
			switch {
			case ml <= simdMaxLen:
				price = p0 - int(tokW[ml<<2|t])
			case off >= simdMaxLen && u.maxOp != 0 && ml > u.maxOp:
				// partsPrice adds the base of each token.
				price = u.partsPrice(p0-tokB, t, ml)
			case off >= simdMaxLen:
				price = pEsc - int(escW[ml-simdMaxLen-1])
			case ml <= 2*simdMaxLen:
				price = p32 - int(tokW[(ml-simdMaxLen)<<2|1])
			case u.maxOp != 0 && ml-simdMaxLen > u.maxOp:
				price, r = u.partsPrice(p32-tokB+u.offPrice(repLong), 0, ml-simdMaxLen), repLong
			default:
				price, r = p64-int(escW[ml-2*simdMaxLen-1]), repLong
			}
			pos := cur + ml
			if pos > lastPos || price < int(opt[pos].price) {
				for lastPos < pos {
					lastPos++
					opt[lastPos] = ultraOpt{price: ultraMaxPrice, litlen: 1}
				}
				opt[pos] = ultraOpt{price: int32(price), off: int32(off), mlen: int32(ml), rep: int32(r)}
			}
		}
	}
	return lastPos
}

// ultraClassicSize returns the size of a match of ml bytes at off after litlen literals in a classic block,
// as ultraClassicCopy, or of a repeat if off is rep. With t5, the block is of type 5.
func ultraClassicSize(off, ml, litlen, rep int, t5 bool) int {
	if off != rep {
		return ultraClassicCopy(off, ml, litlen)
	}
	// Type 5 has no repeats of 26-29 bytes: they take two.
	if t5 && uint(ml-26) < 4 {
		return ultraHdr(ml) + 1
	}
	return ultraHdr(ml)
}

// ultraClassicSteps are the lengths after which ultraClassicSize can change:
// from one to the next, relaxClassic prices a match once.
var ultraClassicSteps = [...]int{0, copy2LitMaxLen, 18, 25, 29, 64, 273, 285, 303, 319, 65565, 65583, 65599, math.MaxInt}

// relaxClassic is relaxSIMD for classic blocks. It goes through the lengths upwards, which reaches the same
// paths: each position gets one length, and all prices are below ultraMaxPrice.
func (u *ultraParser) relaxClassic(cur, lastPos int, ms []ultraMatch, r0 int) int {
	opt := &u.opt
	st := opt[cur]
	rep, litlen := int(st.rep), int(st.litlen)
	t5 := u.ph != nil
	prev, step := 0, 0
	for _, m := range ms {
		off, ml := m.off, 4
		if off == r0 {
			ml = u.minRep
		}
		ml = max(ml, prev+1)
		prev = m.len
		for ml <= m.len {
			for ml > ultraClassicSteps[step+1] {
				step++
			}
			price := int(st.price) + ultraClassicSize(off, ml, litlen, rep, t5)*ultraByte
			for end := min(m.len, ultraClassicSteps[step+1]); ml <= end; ml++ {
				pos := cur + ml
				if pos > lastPos || price < int(opt[pos].price) {
					for lastPos < pos {
						lastPos++
						opt[lastPos] = ultraOpt{price: ultraMaxPrice, litlen: 1}
					}
					opt[pos] = ultraOpt{price: int32(price), off: int32(off), mlen: int32(ml), rep: int32(off)}
				}
			}
		}
	}
	return lastPos
}

// relaxEnts prices the entries es from opt[cur] as relax prices matches, each at its whole length.
// Entries leave the repeat offset as it is.
func (u *ultraParser) relaxEnts(cur, lastPos int, es []ultraEnt) int {
	opt := &u.opt
	st := opt[cur]
	ll := int(st.litlen)
	// A SIMD entry is a token with the literal bit, and the raw bits of its number (SPEC_DICT.md 2.4).
	t := min(ll, 1) << 1
	for _, e := range es {
		pos := cur + int(e.len)
		if pos >= ultraOptNum {
			continue
		}
		var price int
		if u.simd {
			b := bits.Len(uint(e.idx+1)) - 1
			price = int(st.price) + 51 + u.opCost + int(u.st.tokB-u.st.tokW[(simdEntCode+b)<<2|t]) + b<<8
		} else {
			// The price of opt[cur] has the header of the literals, which fused literals don't take.
			price = int(st.price) + (entryCost(ll, int(e.idx))-ultraHdr(ll))*ultraByte
		}
		if pos > lastPos || price < int(opt[pos].price) {
			for lastPos < pos {
				lastPos++
				opt[lastPos] = ultraOpt{price: ultraMaxPrice, litlen: 1}
			}
			opt[pos] = ultraOpt{price: int32(price), off: -e.idx - 1, mlen: e.len, rep: st.rep}
		}
	}
	return lastPos
}

func (u *ultraParser) repAfter(off, ml int) int {
	if u.simd {
		return ultraRepAfter(off, ml)
	}
	return off
}

// parse returns the sequences of src[s0:], after the content src[:s0], starting with repeat offset r0.
// Literals follow the last one.
func (u *ultraParser) parse(src []byte, s0, r0 int) []ultraSeq {
	u.src = src
	n := len(src)
	u.seqs = u.seqs[:0]
	u.hashBits = ultraHashBits(n)
	var heads *[]uint32
	if u.restore {
		heads = u.snap.lend(u)
	} else if size := 1 << u.hashBits; cap(u.hash) < size {
		u.hash = make([]uint32, size)
	} else {
		u.hash = u.hash[:size]
		if u.snap == nil {
			clear(u.hash)
		}
	}
	// Every position writes its children when it is inserted, before the tree can lead to it, so bt needs no clear.
	u.btMask = 1<<bits.Len(uint(u.maxOff)) - 1
	if size := 2 * (u.btMask + 1); cap(u.bt) < size {
		u.bt = make([]uint32, size)
	} else {
		u.bt = u.bt[:size]
	}
	u.next = 0
	if s := u.snap; s != nil {
		if heads == nil {
			copy(u.hash, s.hash)
		}
		copy(u.bt, s.bt)
		u.next = s.next
	}
	// The content of a dictionary goes into the tree first, compared up to its end only,
	// so that the tree of the content doesn't depend on the block, and snap can hold it.
	for u.next < s0 {
		u.next += u.insert(u.next, s0)
	}
	if u.short {
		// Sized like the tree heads, as clearing dominates small blocks.
		u.hash3Bits = uint(min(ultraHash3Bits, max(10, bits.Len(uint(n-1)))))
		if size := 1 << u.hash3Bits; cap(u.hash3) < size {
			u.hash3 = make([]uint32, size)
		} else {
			u.hash3 = u.hash3[:size]
			clear(u.hash3)
		}
	}
	u.next3 = 0
	if u.simd {
		u.st.setPrices()
	}
	opt := &u.opt
	ilimit := n - 8
	ip, anchor, rep := max(s0, 1), s0, r0
	if s0 == 0 && u.ph != nil && !u.simd {
		// No match can start at 0, but an entry can. getAll then inserts 0 as the step to 1 would.
		ip = 0
	}
	for ip < ilimit {
		litlen := ip - anchor
		r0 := u.repFor(rep, litlen)
		ms := u.getAll(ip, n, r0)
		var es []ultraEnt
		if u.ph != nil {
			es = u.entAll(ip, n)
		}
		if len(ms) == 0 && len(es) == 0 {
			ip++
			continue
		}
		opt[0] = ultraOpt{price: int32(u.llPrice(litlen)), litlen: int32(litlen), rep: int32(rep)}
		var last ultraOpt
		lastPos, cur := 0, 0
		if len(ms) > 0 {
			lastPos = ms[len(ms)-1].len
		}
		if lastPos > ultraSufficient {
			last = ultraOpt{mlen: int32(lastPos), off: int32(ms[len(ms)-1].off)}
		} else {
			if len(es) > 0 {
				lastPos = max(lastPos, int(es[0].len))
			}
			for pos := 1; pos <= lastPos; pos++ {
				opt[pos] = ultraOpt{price: ultraMaxPrice, litlen: int32(litlen + pos)}
			}
			if u.simd {
				u.relaxSIMD(0, lastPos, ms, r0)
			} else {
				u.relaxClassic(0, lastPos, ms, r0)
			}
			u.relaxEnts(0, lastPos, es)
			opt[lastPos+1].price = ultraMaxPrice
			immediate := false
			for cur = 1; cur <= lastPos; cur++ {
				inr := ip + cur
				prev := &opt[cur-1]
				ll := int(prev.litlen) + 1
				price := int(prev.price) + u.litPrice(inr-1) + u.llPrice(ll) - u.llPrice(ll-1)
				if price <= int(opt[cur].price) {
					old := opt[cur]
					opt[cur] = ultraOpt{price: int32(price), off: prev.off, mlen: prev.mlen, litlen: int32(ll), rep: prev.rep}
					// zstd's rescue of a match that the literal replaced: the match, then a literal.
					// Classic blocks don't need it, as a literal after a match always costs its header.
					if u.simd && old.litlen == 0 && old.mlen > 0 && inr < n {
						w1 := int(old.price) + u.litPrice(inr) + u.llPrice(1)
						wm := price + u.litPrice(inr) + u.llPrice(ll+1) - u.llPrice(ll)
						if w1 < wm && w1 < int(opt[cur+1].price) {
							old.litlen, old.price = 1, int32(w1)
							opt[cur+1] = old
							if cur+1 > lastPos {
								lastPos = cur + 1
								opt[lastPos+1].price = ultraMaxPrice
							}
						}
					}
				}
				if inr >= ilimit {
					continue
				}
				if cur == lastPos {
					break
				}
				st := opt[cur]
				srep := int(st.rep)
				r0 := u.repFor(srep, int(st.litlen))
				ms = u.getAll(inr, n, r0)
				es = es[:0]
				if u.ph != nil {
					es = u.entAll(inr, n)
				}
				if len(ms) == 0 && len(es) == 0 {
					continue
				}
				if len(ms) > 0 {
					// As relax: a SIMD repeat without literals takes at least 4 bytes. After an entry, which keeps
					// the repeat offset, the 3-byte hash can find a shorter one at the end of the window.
					if L := ms[len(ms)-1]; (L.len > ultraSufficient || cur+L.len >= ultraOptNum || inr+L.len >= n) &&
						(L.len >= 4 || !u.simd || st.litlen > 0 || L.off != srep) {
						last, lastPos, immediate = ultraOpt{mlen: int32(L.len), off: int32(L.off)}, cur+L.len, true
						break
					}
				}
				if u.simd {
					lastPos = u.relaxSIMD(cur, lastPos, ms, r0)
				} else {
					lastPos = u.relaxClassic(cur, lastPos, ms, r0)
				}
				lastPos = u.relaxEnts(cur, lastPos, es)
				opt[lastPos+1].price = ultraMaxPrice
			}
			if !immediate {
				last = opt[lastPos]
				cur = lastPos - int(last.mlen) - int(last.litlen)
			}
		}
		if last.mlen == 0 {
			ip += lastPos
			continue
		}
		// Backtrace from the match of last, which starts at cur.
		u.tmp = u.tmp[:0]
		s, sp := last, cur
		for {
			nx := &opt[sp]
			u.tmp = append(u.tmp, ultraSeq{ll: nx.litlen, off: s.off, ml: s.mlen})
			if nx.mlen == 0 {
				break
			}
			s = *nx
			sp -= int(nx.litlen + nx.mlen)
		}
		prev := anchor
		for _, q := range slices.Backward(u.tmp) {
			if u.simd {
				u.st.update(src[anchor:anchor+int(q.ll)], q, rep)
			}
			u.seqs = append(u.seqs, q)
			// Entries, with negative offsets, keep the repeat offset.
			if q.off > 0 {
				rep = u.repAfter(int(q.off), int(q.ml))
			}
			anchor += int(q.ll + q.ml)
		}
		if u.simd {
			// Rescale when the committed input passes a multiple of ultraRescale. Positions without
			// matches move ip ahead without committing their literals, so compare with the last anchor.
			if (prev-1)/ultraRescale != (anchor-1)/ultraRescale {
				u.st.rescale()
			}
			u.st.setPrices()
		}
		ip = anchor
	}
	if heads != nil {
		// Positions from ilimit on are not inserted.
		u.snap.give(u, heads, ilimit)
	}
	return u.seqs
}

// repFor returns the repeat offset to search after litlen literals. A SIMD operation without literals
// gets no repeat candidate: it would only split the match before it, and it bounds the operations of a block.
func (u *ultraParser) repFor(rep, litlen int) int {
	if u.simd && litlen == 0 {
		return 0
	}
	return rep
}

// ultraEmitSIMD adds seqs and the literals after them to e.
func ultraEmitSIMD(e *simdEncoder, src []byte, seqs []ultraSeq) {
	lit, anchor := e.pos, e.pos
	for _, q := range seqs {
		ml, off := int(q.ml), int(q.off)
		base := anchor + int(q.ll)
		lits := src[lit:base]
		anchor = base + ml
		if off < 0 {
			e.emitEntryLits(lits, -off-1, ml)
			lit = anchor
			continue
		}
		n := ml
		if off < simdMaxLen && n > 2*simdMaxLen {
			n = simdMaxLen
		}
		rep := off == e.rep
		if e.opts.nearAlign {
			// A moved match takes a new offset, so a later repeat of the parse codes its offset.
			off, rep = e.align.choose(src, lit, base, off, n, rep)
		}
		if ml < e.minMatch && (!rep || ml < e.minRep) || e.minNear && !rep && simdTooShort(ml, off) || rep && len(lits) == 0 && ml < 4 {
			// A repeat of the parse that is no longer one, or a match the parse took whole at the end of its window,
			// is shorter than EncoderMinMatch allows, so it stays literals. So does a repeat without literals of
			// under 4 bytes, which the parse doesn't take, but a move can make: the offset it moved to repeats.
			continue
		}
		if rep {
			e.emitRepeatLits(lits, n)
		} else {
			e.emitCopyLits(lits, off, n)
		}
		if e.opts.nearAlign {
			e.align.add(base, n, off)
		}
		if n < ml {
			e.emitCopy(ultraRepAfter(off, ml), ml-n)
			if e.opts.nearAlign {
				e.align.add(base+n, ml-n, ultraRepAfter(off, ml))
			}
		}
		if debugEncode && e.rep != ultraRepAfter(off, ml) {
			panic(fmt.Sprintf("ultra: repeat offset %d, parsed %d", e.rep, ultraRepAfter(off, ml)))
		}
		lit = anchor
	}
	if lit < len(src) {
		e.emitLiterals(src[lit:])
	}
}

// ultraEmitClassic emits seqs and the literals after them to dst, and returns the size, or 0 if src doesn't compress.
// seqs start at s0 with repeat offset r0. With t5, the block is of type 5, and it reports whether it has entries,
// which sink, if set, gets.
func ultraEmitClassic(dst, src []byte, seqs []ultraSeq, s0, r0 int, t5 bool, sink *dictSink) (int, bool) {
	d, anchor, rep := 0, s0, r0
	ents := false
	limit := len(src) - s0 - 5
	for _, q := range seqs {
		lits := src[anchor : anchor+int(q.ll)]
		off, ml, nl := int(q.off), int(q.ml), len(lits)
		// The emitters store up to 12 bytes past the literals, and the assembly ones one more.
		// When that could pass the end of dst, emit to a scratch buffer and keep it only if it fits.
		var full []byte
		fullD := d
		if len(dst)-d < nl+16 {
			full, dst, d = dst, make([]byte, nl+16), 0
		}
		d += ultraEmitOp(dst[d:], lits, off, ml, rep, t5)
		if full != nil {
			if fullD+d > limit {
				return 0, false
			}
			copy(full[fullD:], dst[:d])
			dst, d = full, fullD+d
		}
		if off > 0 {
			sink.copy(anchor+nl-s0, ml, off, off == rep)
			rep = off
		} else {
			ents = true
			sink.entry(-off - 1)
		}
		anchor += nl + ml
		if d > limit {
			return 0, false
		}
	}
	nl := len(src) - anchor
	if d+nl+emitLiteralSizeN(nl) > limit {
		return 0, false
	}
	return d + emitLiteral(dst[d:], src[anchor:]), ents
}

// ultraEmitOp emits lits, then a match of ml bytes at off in the encoding that the parser priced, and returns the size.
// A negative off is entry -off-1 of the phrase book. With t5, the block is of type 5.
func ultraEmitOp(dst, lits []byte, off, ml, rep int, t5 bool) int {
	nl := len(lits)
	switch {
	case off < 0:
		return emitEntry(dst, lits, -off-1)
	case off == rep && t5:
		d := emitLiteral(dst, lits)
		return d + emitRepeatT5(dst[d:], ml)
	case off == rep:
		d := emitLiteral(dst, lits)
		return d + emitRepeat(dst[d:], ml)
	case nl >= 1 && nl <= maxCopy2Lits && off >= minCopy2Offset && off <= maxCopy2Offset && ml <= copy2LitMaxLen:
		return emitCopyLits2(dst, lits, off, ml)
	case nl >= 1 && nl <= maxCopy3Lits && off >= minCopy3Offset:
		return emitCopyLits3(dst, lits, off, ml)
	}
	d := emitLiteral(dst, lits)
	// emitCopy takes Copy1 up to its offset limit, where Copy2 can be smaller.
	if off >= minCopy2Offset && off <= maxCopy2Offset && ultraCopy2Size(ml) <= ultraClassicCopy(off, ml, 0) {
		return d + encodeCopy2(dst[d:], off, ml)
	}
	return d + emitCopy(dst[d:], off, ml)
}
