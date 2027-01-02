//go:build lean

package minlz

import (
	"math/bits"
	"slices"
)

// asmEncoder has the fields of simdEncoder that parseAsm and what it calls use. go2lean cannot read
// simdEncoder: its other fields have types that it has no model of, and tail keeps a part of src. proofs/check/gocopy.py makes the methods here from
// those of simdEncoder, and proofs/check/check.py fails if one of them is not the same. They leave out what does not change these fields:
//   - race, asmPhrases and simdAsmHook, which are for tests, and copied and e.sink, which are for a sink: parse does not use the assembly with one
//   - e.tail = lits in emitLiterals
//   - what endChunk does with the streams of a chunk: it moves them to e.spill, or codes them to e.out and e.chunkRecs. The calls of
//     inside are where it takes parts of the streams.
//
// They also have three things in another form: the loop of longLits is in its callers, longStart, longStep, longSize,
// longPart, longEnd and longNext are parts of emitLong, superFast, fastest and balanced are those of parse, shortCopy and shortRepeat are those of emitCopyLits and emitRepeatLits, binary.LittleEndian.PutUint32 is four stores, and the result of
// copy has a name. putOff is e.putBits(e.putOffset(offset)). entryLits is a part of emitEntryLits, and tabsFor and tabsForB are those of runAsm and runAsmB. tabFor stands for keyTab, and classB for a pointer into dictBClasses.
type asmEncoder struct {
	simdStreams
	deltaDiv, maxOp, splitBelow, splitCost, chunkPos, tok0, tokStart int
	splitLen                                                         uint
	noOverlap, budget, deltaShort, minNear                           bool
	big                                                              bool // opts.bigChunks
	keys                                                             uint8
	book                                                             *dictPhrases // dict.phrases
}

// counts is how far the streams can be filled: Fit of proofs/Minlz/Simd/Encode/Abi.lean, but for pos and rep. more is 1 if the literals and the offset of the next operation can be there.
//
//lean:def s.tok.size = 32768 ∧ s.ll.size = 32768 ∧ s.offc.size = 32768 ∧ s.esc.size = 65536 ∧ s.raw.size = 131075 ∧ 0 ≤ s.nTok.toInt ∧ s.nTok.toInt ≤ 32768 ∧ 0 ≤ s.nLL.toInt ∧ s.nLL.toInt ≤ s.nTok.toInt + more.toInt ∧ 0 ≤ s.nOffc.toInt ∧ s.nOffc.toInt ≤ s.nTok.toInt + more.toInt ∧ 0 ≤ s.nEsc.toInt ∧ s.nEsc.toInt ≤ 2 * s.nTok.toInt + more.toInt ∧ 0 ≤ s.nRaw.toInt ∧ 8 * s.nRaw.toInt + s.nacc.toInt ≤ 20 * (s.nTok.toInt + more.toInt) + 32 ∧ 0 ≤ s.nacc.toInt ∧ s.nacc.toInt < 32 ∧ s.acc.toNat < 2 ^ s.nacc.toInt.toNat ∧ 0 ≤ s.nLits.toInt ∧ s.nLits.toInt ≤ s.lits.data.size ∧ 0 ≤ s.pos.toInt ∧ 0 < s.rep.toInt
func counts(s simdStreams, more int) bool { return true }

// options is what reset and parse make of the options of a block that the assembly takes: there are no delta literals, and a chunk begins at tokStart.
//
//lean:def e.deltaDiv.toInt = 0 ∧ 64 ≤ e.maxOp.toInt ∧ e.maxOp.toInt ≤ 288 ∧ e.splitLen.toNat < 2 ^ 63 ∧ 0 ≤ e.splitBelow.toInt ∧ e.splitBelow.toInt ≤ 64 ∧ 0 ≤ e.tokStart.toInt ∧ e.tokStart.toInt < 32768 ∧ e.tokStart.toInt ≤ e.simdStreams.nTok.toInt ∧ (e.big = true → e.tokStart.toInt = 0)
func options(e asmEncoder) bool { return true }

// others is that only the streams of e can have changed.
//
//lean:def ∃ s, e = { e0 with simdStreams := s }
func others(e, e0 asmEncoder) bool { return true }

// opened is that a block with keys has a phrase book that the assembly can use.
//
//lean:def e.keys ≠ 0 → ∃ b, e.book = some b ∧ phrases b.buf b.dir b.count
func opened(e asmEncoder) bool { return true }

// sameBook is that the keys and the phrase book are the same.
//
//lean:def e.keys = e0.keys ∧ e.book = e0.book
func sameBook(e, e0 asmEncoder) bool { return true }

// indexed is that t is a table of phrases with 1<<b entries, with the parts of a phrase book.
//
//lean:def ∃ d n, t = some d ∧ (d.t.data.size : Int) = slots b ∧ phrases d.buf d.dir n
func indexed(t *phraseTab, b uint8) bool { return true }

// indexes is that there are no tables of phrases, or those that parser k reads.
//
//lean:def pb = none ∨ match k.toInt with | 0 => indexed pb 13 | 1 => indexed pb 15 | 2 => indexed pb 17 ∧ indexed pbs 14 | 3 => indexed pb 13 | 4 => indexed pb 14 | _ => indexed pb 16 ∧ indexed pbs 13
func indexes(pb, pbs *phraseTab, k int) bool { return true }

// indexesB is the same with the tables of a dictionary, for blocks of class c.
//
//lean:def pb = none ∨ match k.toInt, c.toInt with | 1, 0 => indexed pb 9 | 1, 1 => indexed pb 10 | 1, 2 => indexed pb 12 | 1, _ => indexed pb 13 | _, 0 => indexed pb 12 ∧ indexed pbs 9 | _, 1 => indexed pb 13 ∧ indexed pbs 11 | _, 2 => indexed pb 15 ∧ indexed pbs 12 | _, _ => indexed pb 16 ∧ indexed pbs 13
func indexesB(pb, pbs *phraseTab, k, c int) bool { return true }

// sameTab is that t is t0.
//
//lean:def t = t0
func sameTab(t, t0 *phraseTab) bool { return true }

// tabFor stands for keyTab. keyTabCopy has what that does, and says how many entries the table has. What is in them is not said here, and the assembly does not need it.
// The table that keyTab returns has dir and buf of p. Here they are copies, as go2lean allows no second name for memory that a function gets a pointer to: the contracts of callAsm and callAsmB say that nothing writes to them.
//
//lean:requires p != nil && bookOk(p) && 8 <= bits && bits <= 17
//lean:ensures indexed(result, bits)
func (p *dictPhrases) tabFor(hash, bits uint8) *phraseTab {
	dir := new([65536]uint32)
	*dir = *p.dir
	return &phraseTab{t: make([]uint64, 1<<bits), dir: dir, buf: slices.Clone(p.buf)}
}

// inside is where endChunk takes the part [lo:hi] of an array of n bytes.
//
//lean:requires 0 <= lo && lo <= hi && hi <= n
func inside(lo, hi, n int) {}

// deltaLits stands for the method of simdEncoder. Nothing calls it, as the assembly parsers are for blocks without delta literals.
//
//lean:requires false
func (e *asmEncoder) deltaLits(lits []byte, rep int) {}

// inGo stands for a parser in Go: these proofs say nothing of what it leaves in e. Its body writes to e so that the model has a new e after it.
//
//lean:trusted
//lean:ensures e != nil
func (e *asmEncoder) inGo() { *e = asmEncoder{} }

// fits is that v has n bits at most.
//
//lean:def v.toNat < 2 ^ n.toInt.toNat
func fits(v uint64, n int) bool { return true }

// parted is that EncoderSplitLong makes operations of 32 bytes of n: uint(n-simdMaxLen-1) < s.
//
//lean:def 33 ≤ n.toInt ∧ n.toInt - 33 < s.toNat
func parted(n int, s uint) bool { return true }

// lenRaw and lenOffc are the sizes of these arrays, which a proof does not know otherwise.
//
//lean:def s.raw.size = 131075
func lenRaw(s simdStreams) bool { return true }

//lean:def s.offc.size = 32768
func lenOffc(s simdStreams) bool { return true }

// arrays is that the arrays of s have their sizes.
//
//lean:def s.tok.size = 32768 ∧ s.ll.size = 32768 ∧ s.offc.size = 32768 ∧ s.esc.size = 65536 ∧ s.raw.size = 131075
func arrays(s simdStreams) bool { return true }

// onlyBits is that only what putBits sets can have changed.
//
//lean:def (∃ raw nRaw acc nacc, e = { e0 with simdStreams := { e0.simdStreams with raw := raw, nRaw := nRaw, acc := acc, nacc := nacc } })
func onlyBits(e, e0 asmEncoder) bool { return true }

// onlyOffc is that only what putOffset sets can have changed.
//
//lean:def ∃ offc nOffc, e = { e0 with simdStreams := { e0.simdStreams with offc := offc, nOffc := nOffc } }
func onlyOffc(e, e0 asmEncoder) bool { return true }

// flushed is that endChunk has moved some of the pending bits of e0 to raw.
//
//lean:def (∃ raw nRaw acc nacc, e = { e0 with simdStreams := { e0.simdStreams with raw := raw, nRaw := nRaw, acc := acc, nacc := nacc } }) ∧ e.simdStreams.raw.size = e0.simdStreams.raw.size ∧ 0 ≤ e.simdStreams.nRaw.toInt ∧ -8 < e.simdStreams.nacc.toInt ∧ 8 * e.simdStreams.nRaw.toInt + e.simdStreams.nacc.toInt = 8 * e0.simdStreams.nRaw.toInt + e0.simdStreams.nacc.toInt
func flushed(e, e0 asmEncoder) bool { return true }

//lean:requires e != nil && arrays(e.simdStreams) && e.big == o.bigChunks && 0 <= s0 && s0 <= len(src) && 16 <= len(src) && len(src) <= 8388608 && 1 <= rep && (rep <= s0 || rep == 1)
//lean:requires o.splitLong <= 2 && o.maxLen <= 3 && o.noOverlap <= 3 && (s0 > 0 ==> s0+8 <= len(content) && s0+dictTail <= len(src))
//lean:requires keys != 0 ==> e.book != nil && bookOk(e.book) && (atLevel(level, LevelSuperFastSIMD) ==> keys == simdSuperFastKeys) && (atLevel(level, LevelFastestSIMD) ==> keys == simdFastKeys) && (atLevel(level, LevelBalancedSIMD) ==> keys == simdBetterKeys)
//lean:ensures e != nil
func (e *asmEncoder) parse(src []byte, level int, s0, rep int, keys uint8, sink bool, o encodeOpts, content []byte) {
	delta := 0
	if level&LevelSIMDDelta != 0 {
		delta = -1
	}
	// The assembly parsers don't report to a sink.
	asmOK := simdEncAsm && !sink
	// The assembly parsers don't split long operations, limit offsets or skip short matches, except as Balanced's
	// limits by offset, which take EncoderMinMatch(1).
	asmOK = asmOK && o.splitLong == 0 && o.maxLen == 0 && o.backRef == 0 && o.minMatch <= 1
	asm := asmOK && delta == 0 && !simdNoOverlap && o.noOverlap == 0 && !simdLongRuns
	e.keys = keys
	if o.litOnly {
		return
	}
	// EncoderNoOverlap splits every match below its offset that overlaps, whatever the operations cost.
	e.noOverlap, e.budget = simdNoOverlap || simdSplitBelow[o.noOverlap] >= simdMaxLen, false
	// After the content of a dictionary, at e.pos > 0, the tables come from the dictionary.
	switch level &^ LevelSIMDDelta {
	case LevelSuperFastSIMD:
		if delta == 0 && o.noOverlap < 3 {
			// Without the option, it splits the matches below 32 that overlap while a chunk's budget lasts. Not with
			// delta literals: the no-overlap flag raises their references, so a chunk can't drop it at the budget.
			// Its assembly parsers leave the matches below 32 that overlap to Go, which makes simdLongRuns moot.
			asm = asmOK
			if o.noOverlap == 0 {
				e.noOverlap, e.budget = true, !simdNoOverlap
			}
		}
		e.reset(src, delta, s0, rep, o)
		e.superFast(src, level, asm, content)
	case LevelFastestSIMD:
		e.reset(src, delta, s0, rep, o)
		e.fastest(src, level, asm, content)
	case LevelBalancedSIMD:
		// Its assembly parsers don't move near matches.
		asm = asm && !o.nearAlign
		e.reset(src, delta, s0, rep, o)
		e.balanced(src, level, asm, content)
	default:
		return
	}
	if asm && e.nTok > e.tok0 {
		e.endChunk()
	}
}

//lean:requires e != nil && opened(*e) && 0 <= e.pos && e.pos <= len(src) && (asm && e.keys != 0 ==> e.keys == simdSuperFastKeys) && 16 <= len(src) && len(src) <= 8388608 && atLevel(level, LevelSuperFastSIMD) && (asm ==> e != nil && options(*e) && counts(e.simdStreams, 0) && e.nTok < 32768 && (e.rep <= e.pos || e.rep <= 1) && 16 <= len(src) && len(src) <= 8388608 && e.pos <= len(src) && len(e.lits) <= len(src) && e.nLits+len(src) <= e.pos+len(e.lits)) && (e.pos > 0 ==> 0 <= e.pos && e.pos+8 <= len(content) && e.pos+dictTail <= len(src) && len(e.lits) == len(src)-e.pos)
//lean:ensures e != nil && (asm ==> e != nil && options(*e) && counts(e.simdStreams, 0))
func (e *asmEncoder) superFast(src []byte, level int, asm bool, content []byte) {
	switch {
	case e.keys != 0:
		e.parsePhrases(src, level, simdAsmFast, asm, content)
	case e.pos > 0:
		e.parseDict(src, level, simdAsmFast, asm, content)
	case asm && len(src) <= 64<<10:
		e.parseAsm(src, simdAsmFast64K)
	case len(src) <= 64<<10:
		e.inGo()
	case asm:
		e.parseAsm(src, simdAsmFast)
	default:
		e.inGo()
	}
}

//lean:requires e != nil && opened(*e) && 0 <= e.pos && e.pos <= len(src) && (asm && e.keys != 0 ==> e.keys == simdFastKeys) && 16 <= len(src) && len(src) <= 8388608 && atLevel(level, LevelFastestSIMD) && (asm ==> e != nil && options(*e) && counts(e.simdStreams, 0) && e.nTok < 32768 && (e.rep <= e.pos || e.rep <= 1) && 16 <= len(src) && len(src) <= 8388608 && e.pos <= len(src) && len(e.lits) <= len(src) && e.nLits+len(src) <= e.pos+len(e.lits)) && (e.pos > 0 ==> 0 <= e.pos && e.pos+8 <= len(content) && e.pos+dictTail <= len(src) && len(e.lits) == len(src)-e.pos)
//lean:ensures e != nil && (asm ==> e != nil && options(*e) && counts(e.simdStreams, 0))
func (e *asmEncoder) fastest(src []byte, level int, asm bool, content []byte) {
	switch {
	case e.keys != 0:
		e.parsePhrases(src, level, simdAsmBlock, asm, content)
	case e.pos > 0:
		e.parseDict(src, level, simdAsmBlock, asm, content)
	case asm && len(src) <= 64<<10:
		e.parseAsm(src, simdAsmBlock64K)
	case len(src) <= 64<<10:
		e.inGo()
	case asm:
		e.parseAsm(src, simdAsmBlock)
	default:
		e.inGo()
	}
}

//lean:requires e != nil && opened(*e) && 0 <= e.pos && e.pos <= len(src) && (asm && e.keys != 0 ==> e.keys == simdBetterKeys) && 16 <= len(src) && len(src) <= 8388608 && atLevel(level, LevelBalancedSIMD) && (asm ==> e != nil && options(*e) && counts(e.simdStreams, 0) && e.nTok < 32768 && (e.rep <= e.pos || e.rep <= 1) && 16 <= len(src) && len(src) <= 8388608 && e.pos <= len(src) && len(e.lits) <= len(src) && e.nLits+len(src) <= e.pos+len(e.lits)) && (e.pos > 0 ==> 0 <= e.pos && e.pos+8 <= len(content) && e.pos+dictTail <= len(src) && len(e.lits) == len(src)-e.pos)
//lean:ensures e != nil && (asm ==> e != nil && options(*e) && counts(e.simdStreams, 0))
func (e *asmEncoder) balanced(src []byte, level int, asm bool, content []byte) {
	switch {
	case e.keys != 0:
		e.parsePhrases(src, level, simdAsmBetter, asm, content)
	case e.pos > 0:
		e.parseDict(src, level, simdAsmBetter, asm, content)
	case asm && len(src) <= 64<<10:
		e.parseAsm(src, simdAsmBetter64K)
	case len(src) <= 64<<10:
		e.inGo()
	case asm:
		e.parseAsm(src, simdAsmBetter)
	default:
		e.inGo()
	}
}

//lean:requires e != nil && arrays(e.simdStreams) && e.big == o.bigChunks && 0 <= s0 && s0 <= len(src) && len(src) <= 8388608 && 1 <= rep && (rep <= s0 || rep == 1)
//lean:requires o.splitLong <= 2 && o.maxLen <= 3 && o.noOverlap <= 3
//lean:ensures e != nil && sameBook(*e, *old(e)) && (deltaDiv == 0 ==> options(*e) && counts(e.simdStreams, 0)) && e.nTok < 32768 && (e.rep <= e.pos || e.rep <= 1) && e.pos == s0 && len(e.lits) == len(src)-s0 && e.nLits == 0
func (e *asmEncoder) reset(src []byte, deltaDiv, s0, rep int, o encodeOpts) {
	n := len(src) - s0
	e.lits = make([]byte, n)
	e.tokStart = 0
	switch {
	case o.litOnly:
		// Literals only have no chunks.
	case o.bigChunks:
	case o.smallChunks:
		e.tokStart = simdChunkOps - simdSmallChunkOps
	}
	e.nTok, e.tok0, e.nLL, e.nOffc, e.nEsc, e.nRaw, e.nLits, e.ents = e.tokStart, e.tokStart, 0, 0, 0, 0, 0, 0
	e.acc, e.nacc, e.overlap, e.deltaShort, e.splitCost, e.chunkPos = 0, 0, false, false, 0, s0
	e.pos, e.rep, e.deltaDiv = s0, rep, deltaDiv
	e.splitLen = simdSplit[o.splitLong]
	e.minNear = o.minMatch == 1
	e.maxOp = simdMaxOps[o.maxLen]
	e.splitBelow = simdSplitBelow[o.noOverlap]
	if e.noOverlap {
		e.splitBelow = max(e.splitBelow, simdMaxLen)
	}
}

//lean:requires e != nil && opened(*e) && options(*e) && counts(e.simdStreams, 0) && e.nTok < 32768 && (e.rep <= e.pos || e.rep <= 1)
//lean:requires 16 <= len(src) && len(src) <= 8388608 && e.pos <= len(src) && len(e.lits) <= len(src) && e.nLits+len(src) <= e.pos+len(e.lits)
//lean:requires 0 <= k && k <= 5
//lean:ensures e != nil && options(*e) && counts(e.simdStreams, 0) && e.pos == len(src) && same(src, old(src))
func (e *asmEncoder) parseAsm(src []byte, k int) {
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

//lean:requires e != nil && opened(*e) && options(*e) && counts(e.simdStreams, 0) && e.nTok < 32768 && (e.rep <= e.pos || e.rep <= 1)
//lean:requires 16 <= len(src) && len(src) <= 8388608 && e.pos <= len(src) && len(e.lits) <= len(src) && e.nLits+len(src) <= e.pos+len(e.lits)
//lean:requires 0 <= k && k <= 5 && len(tab) == tabSize(k) && tabBefore(tab, k, e.pos, 0)
//lean:ensures e != nil && options(*e) && counts(e.simdStreams, 0) && e.pos == len(src) && same(src, old(src)) && len(tab) == len(old(tab))
func (e *asmEncoder) runAsm(src []byte, k int, tab []byte) {
	e.asmSite = 0
	pb, pbs := e.tabsFor(k)
	maxOff := e.betterMaxOff(len(src) - e.pos)
	//lean:invariant e != nil && options(*e) && counts(e.simdStreams, 0) && e.nTok < 32768 && (e.rep <= e.pos || e.rep <= 1)
	//lean:invariant 16 <= len(src) && len(src) <= 8388608 && e.pos <= len(src) && len(e.lits) <= len(src) && e.nLits+len(src) <= e.pos+len(e.lits) && (e.asmSite == 1 ==> 2 <= e.pos)
	//lean:invariant same(src, old(src)) && len(tab) == tabSize(k) && tabBefore(tab, k, e.pos, 0)
	//lean:invariant indexes(pb, pbs, k)
	//lean:decreases len(src) - e.pos
	for {
		var r int
		r = e.callAsm(src, k, tab, maxOff, pb, pbs)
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

//lean:trusted
//lean:same_pointers
//lean:requires e != nil && options(*e) && counts(e.simdStreams, 0) && e.nTok < 32768 && (e.rep <= e.pos || e.rep <= 1)
//lean:requires 16 <= len(src) && len(src) <= 8388608 && e.pos <= len(src) && len(e.lits) <= len(src) && e.nLits+len(src) <= e.pos+len(e.lits) && (e.asmSite == 1 ==> 2 <= e.pos)
//lean:requires 0 <= k && k <= 5 && len(tab) == tabSize(k) && tabBefore(tab, k, e.pos, 0)
//lean:requires indexes(pb, pbs, k)
//lean:ensures same(src, old(src)) && len(tab) == len(old(tab)) && e != nil && others(*e, *old(e)) && len(e.lits) == len(old(e.lits))
//lean:ensures counts(e.simdStreams, 0) && old(e.nTok) <= e.nTok && old(e.pos) <= e.pos && (e.rep <= e.pos || e.rep <= 1)
//lean:ensures e.pos <= len(src) && e.nLits+len(src) <= e.pos+len(e.lits)
//lean:ensures 0 <= r && r <= 4 && (r != simdAsmFull ==> r == simdAsmDone || e.nTok < 32768)
//lean:ensures r == simdAsmFull ==> old(e.pos) < e.pos && tabBefore(tab, k, e.pos, 0) && (e.asmSite == 1 ==> 2 <= e.pos)
//lean:ensures simdAsmCopy <= r ==> e.pos <= e.asmBase && 0 < e.asmLen && e.asmLen <= len(src)-e.asmBase
//lean:ensures simdAsmCopy <= r ==> tabBefore(tab, k, e.asmBase, e.asmLen) && (e.asmSite == 1 ==> 2 <= e.asmBase+e.asmLen)
//lean:ensures r == simdAsmCopy ==> 0 < e.asmOff && e.asmOff <= e.asmBase
//lean:ensures r == simdAsmRepeat ==> e.rep <= e.asmBase
//lean:ensures r == simdAsmEntry ==> pb != nil && 0 <= e.asmOff && e.asmOff < 65535
//lean:ensures sameTab(pb, old(pb)) && sameTab(pbs, old(pbs))
func (e *asmEncoder) callAsm(src []byte, k int, tab []byte, maxOff [2]int, pb, pbs *phraseTab) (r int) {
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
	return r
}

// sameWords is that b is b0.
//
//lean:def b = b0
func sameWords(b, b0 []uint32) bool { return true }

// held is that t is a table of a dictionary, whose content is what src has in front of the bytes that s.lits is for: Table of proofs/Minlz/Simd/Encode/Abi.lean.
//
//lean:def (∃ b : Nat, 1 ≤ b ∧ b ≤ 32 ∧ t.data.size = 2 ^ b) ∧ ∀ i : Nat, i < t.data.size → ((t.data[i]!).toNat : Int) < max ((src.data.size : Int) - s.lits.data.size) 1
func held(t []uint32, src []byte, s simdStreams) bool { return true }

//lean:requires e != nil && opened(*e) && options(*e) && counts(e.simdStreams, 0) && e.nTok < 32768 && (e.rep <= e.pos || e.rep <= 1)
//lean:requires 16 <= len(src) && len(src) <= 8388608 && e.pos <= len(src) && len(e.lits) <= len(src) && e.nLits+len(src) <= e.pos+len(e.lits)
//lean:requires simdAsmBlock <= k && k <= simdAsmBetter && 0 <= c && c <= 3 && len(t) == wordsSize(k, c) && wordsBefore(t, e.pos, 0)
//lean:requires held(dt, src, e.simdStreams) && (k == simdAsmBetter ==> len(dts) == len(dt) && held(dts, src, e.simdStreams))
//lean:ensures e != nil && options(*e) && counts(e.simdStreams, 0) && e.pos == len(src) && same(src, old(src)) && sameWords(dt, old(dt)) && sameWords(dts, old(dts)) && len(t) == len(old(t))
func (e *asmEncoder) runAsmB(src []byte, k, c int, t, dt, dts []uint32) {
	e.asmSite = 0
	pb, pbs := e.tabsForB(k, c)
	maxOff := e.betterMaxOff(len(src) - e.pos)
	//lean:invariant e != nil && options(*e) && counts(e.simdStreams, 0) && e.nTok < 32768 && (e.rep <= e.pos || e.rep <= 1)
	//lean:invariant 16 <= len(src) && len(src) <= 8388608 && e.pos <= len(src) && len(e.lits) <= len(src) && e.nLits+len(src) <= e.pos+len(e.lits) && (e.asmSite == 1 ==> 2 <= e.pos)
	//lean:invariant same(src, old(src)) && sameWords(dt, old(dt)) && sameWords(dts, old(dts)) && len(e.lits) == len(old(e.lits)) && len(t) == wordsSize(k, c) && wordsBefore(t, e.pos, 0)
	//lean:invariant indexesB(pb, pbs, k, c)
	//lean:decreases len(src) - e.pos
	for {
		var r int
		r = e.callAsmB(src, k, c, t, dt, dts, maxOff, pb, pbs)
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

//lean:trusted
//lean:same_pointers
//lean:requires e != nil && options(*e) && counts(e.simdStreams, 0) && e.nTok < 32768 && (e.rep <= e.pos || e.rep <= 1)
//lean:requires 16 <= len(src) && len(src) <= 8388608 && e.pos <= len(src) && len(e.lits) <= len(src) && e.nLits+len(src) <= e.pos+len(e.lits) && (e.asmSite == 1 ==> 2 <= e.pos)
//lean:requires simdAsmBlock <= k && k <= simdAsmBetter && 0 <= c && c <= 3 && len(t) == wordsSize(k, c) && wordsBefore(t, e.pos, 0)
//lean:requires held(dt, src, e.simdStreams) && (k == simdAsmBetter ==> len(dts) == len(dt) && held(dts, src, e.simdStreams))
//lean:requires indexesB(pb, pbs, k, c)
//lean:ensures same(src, old(src)) && sameWords(dt, old(dt)) && sameWords(dts, old(dts)) && len(t) == len(old(t)) && e != nil && others(*e, *old(e)) && len(e.lits) == len(old(e.lits))
//lean:ensures counts(e.simdStreams, 0) && old(e.nTok) <= e.nTok && old(e.pos) <= e.pos && (e.rep <= e.pos || e.rep <= 1)
//lean:ensures e.pos <= len(src) && e.nLits+len(src) <= e.pos+len(e.lits)
//lean:ensures 0 <= r && r <= 4 && (r != simdAsmFull ==> r == simdAsmDone || e.nTok < 32768)
//lean:ensures r == simdAsmFull ==> old(e.pos) < e.pos && wordsBefore(t, e.pos, 0) && (e.asmSite == 1 ==> 2 <= e.pos)
//lean:ensures simdAsmCopy <= r ==> e.pos <= e.asmBase && 0 < e.asmLen && e.asmLen <= len(src)-e.asmBase
//lean:ensures simdAsmCopy <= r ==> wordsBefore(t, e.asmBase, e.asmLen) && (e.asmSite == 1 ==> 2 <= e.asmBase+e.asmLen)
//lean:ensures r == simdAsmCopy ==> 0 < e.asmOff && e.asmOff <= e.asmBase
//lean:ensures r == simdAsmRepeat ==> e.rep <= e.asmBase
//lean:ensures r == simdAsmEntry ==> pb != nil && 0 <= e.asmOff && e.asmOff < 65535
//lean:ensures sameTab(pb, old(pb)) && sameTab(pbs, old(pbs))
func (e *asmEncoder) callAsmB(src []byte, k, c int, t, dt, dts []uint32, maxOff [2]int, pb, pbs *phraseTab) (r int) {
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
	return r
}

//lean:requires e != nil
func (e *asmEncoder) betterMaxOff(n int) [2]int {
	m := simdBetterMaxOff(n)
	if e.minNear {
		m = [2]int{0, min(m[1], simdNearOff)}
	}
	return m
}

//lean:requires e != nil && options(*e) && counts(e.simdStreams, 0) && e.pos+len(lits) <= 8388608
//lean:ensures e != nil && options(*e) && counts(e.simdStreams, 0) && e.pos == old(e.pos)+len(lits)
func (e *asmEncoder) emitLiterals(lits []byte) {
	e.pos += len(lits)
}

//lean:requires e != nil && options(*e) && counts(e.simdStreams, 0) && e.nTok < 32768 && (e.rep <= e.pos || e.rep <= 1)
//lean:requires 0 < length && 0 < offset && offset <= e.pos+len(lits) && e.pos+len(lits)+length <= 8388608
//lean:ensures e != nil && options(*e) && counts(e.simdStreams, 0) && e.nTok < 32768 && (e.rep <= e.pos || e.rep <= 1) && len(e.lits) == len(old(e.lits)) && e.asmSite == old(e.asmSite)
//lean:ensures e.pos == old(e.pos)+len(old(lits))+length && e.nLits <= old(e.nLits)+len(old(lits))
func (e *asmEncoder) emitCopyLits(lits []byte, offset, length int) {
	if !e.oneLen(len(lits)) {
		//lean:invariant e != nil && options(*e) && counts(e.simdStreams, 0) && e.nTok < 32768 && (e.rep <= e.pos || e.rep <= 1) && e.rep == old(e.rep) && len(e.lits) == len(old(e.lits)) && e.asmSite == old(e.asmSite)
		//lean:invariant old(e.pos) <= e.pos && e.pos+len(lits) == old(e.pos)+len(old(lits)) && e.nLits-old(e.nLits) <= e.pos-old(e.pos)
		//lean:decreases len(lits)
		for !(len(lits) <= e.maxOp && uint(len(lits)-simdMaxLen-1) >= e.splitLen) {
			n := e.maxOp
			if uint(len(lits)-simdMaxLen-1) < e.splitLen {
				n = simdMaxLen
			}
			e.emitLong(lits[:n], e.rep, 1, 0)
			lits = lits[n:]
		}
	}
	prev := e.rep
	e.rep = offset
	e.putOff(offset)
	if len(lits) > simdMaxLen || length > simdMaxLen || offset < length && offset < e.splitBelow {
		e.emitLong(lits, prev, 0, length)
		return
	}
	e.shortCopy(lits, prev, offset, length)
	if e.nTok == simdChunkOps {
		e.endChunk()
	}
}

//lean:requires e != nil && options(*e) && counts(e.simdStreams, 1) && e.nLL <= e.nTok && e.nTok < 32768 && len(lits) <= 32 && 0 < length && length <= 32 && e.pos <= 8388608
//lean:ensures e != nil && options(*e) && counts(e.simdStreams, 0) && len(e.lits) == len(old(e.lits)) && e.asmSite == old(e.asmSite) && e.nTok == old(e.nTok)+1 && e.rep == old(e.rep) && e.pos == old(e.pos)+len(lits)+length && e.nLits <= old(e.nLits)+len(lits)
func (e *asmEncoder) shortCopy(lits []byte, prev, offset, length int) {
	var t byte
	if len(lits) > 0 {
		t = 2
		e.ll[e.nLL] = byte(len(lits))
		e.nLL++
		if e.deltaDiv != 0 {
			e.deltaLits(lits, prev)
		} else {
			c := copy(e.lits[e.nLits:], lits)
			e.nLits += c
		}
		e.pos += len(lits)
	}
	e.overlap = e.overlap || offset < length
	e.tok[e.nTok] = t | byte(length)<<2
	e.nTok++
	e.pos += length
}

//lean:requires e != nil && options(*e) && counts(e.simdStreams, 0) && e.nTok < 32768 && (e.rep <= e.pos || e.rep <= 1)
//lean:requires 0 < length && e.rep <= e.pos+len(lits) && e.pos+len(lits)+length <= 8388608
//lean:ensures e != nil && options(*e) && counts(e.simdStreams, 0) && e.nTok < 32768 && (e.rep <= e.pos || e.rep <= 1) && len(e.lits) == len(old(e.lits)) && e.asmSite == old(e.asmSite)
//lean:ensures e.pos == old(e.pos)+len(old(lits))+length && e.nLits <= old(e.nLits)+len(old(lits))
func (e *asmEncoder) emitRepeatLits(lits []byte, length int) {
	if !e.oneLen(len(lits)) {
		//lean:invariant e != nil && options(*e) && counts(e.simdStreams, 0) && e.nTok < 32768 && (e.rep <= e.pos || e.rep <= 1) && e.rep == old(e.rep) && len(e.lits) == len(old(e.lits)) && e.asmSite == old(e.asmSite)
		//lean:invariant old(e.pos) <= e.pos && e.pos+len(lits) == old(e.pos)+len(old(lits)) && e.nLits-old(e.nLits) <= e.pos-old(e.pos)
		//lean:decreases len(lits)
		for !(len(lits) <= e.maxOp && uint(len(lits)-simdMaxLen-1) >= e.splitLen) {
			n := e.maxOp
			if uint(len(lits)-simdMaxLen-1) < e.splitLen {
				n = simdMaxLen
			}
			e.emitLong(lits[:n], e.rep, 1, 0)
			lits = lits[n:]
		}
	}
	if len(lits) > simdMaxLen || length > simdMaxLen || e.rep < length && e.rep < e.splitBelow {
		e.emitLong(lits, e.rep, 1, length)
		return
	}
	e.shortRepeat(lits, length)
	if e.nTok == simdChunkOps {
		e.endChunk()
	}
}

//lean:requires e != nil && options(*e) && counts(e.simdStreams, 1) && e.nLL <= e.nTok && e.nTok < 32768 && len(lits) <= 32 && 0 < length && length <= 32 && e.pos <= 8388608
//lean:ensures e != nil && options(*e) && counts(e.simdStreams, 0) && len(e.lits) == len(old(e.lits)) && e.asmSite == old(e.asmSite) && e.nTok == old(e.nTok)+1 && e.rep == old(e.rep) && e.pos == old(e.pos)+len(lits)+length && e.nLits <= old(e.nLits)+len(lits)
func (e *asmEncoder) shortRepeat(lits []byte, length int) {
	t := byte(1)
	if len(lits) > 0 {
		t |= 2
		e.ll[e.nLL] = byte(len(lits))
		e.nLL++
		if e.deltaDiv != 0 {
			e.deltaLits(lits, e.rep)
		} else {
			c := copy(e.lits[e.nLits:], lits)
			e.nLits += c
		}
		e.pos += len(lits)
	}
	e.overlap = e.overlap || e.rep < length
	e.tok[e.nTok] = t | byte(length)<<2
	e.nTok++
	e.pos += length
}

//lean:requires e != nil && e.splitLen <= 1<<63-1 && 0 <= n
//lean:ensures result ==> n <= e.maxOp
//lean:ensures !result ==> n > e.maxOp || parted(n, e.splitLen)
func (e *asmEncoder) oneLen(n int) bool {
	return n <= e.maxOp && uint(n-simdMaxLen-1) >= e.splitLen
}

//lean:requires e != nil && options(*e) && counts(e.simdStreams, 1) && e.nLL <= e.nTok && e.nEsc <= 2*e.nTok && e.nTok < 32768 && len(lits) <= 288 && 0 <= length
//lean:requires (e.rep <= e.pos+len(lits) || length == 0 && e.rep <= 1) && e.pos+len(lits)+length <= 8388608
//lean:ensures e != nil && options(*e) && counts(e.simdStreams, 0) && e.nTok < 32768 && (e.rep <= e.pos || e.rep <= 1) && len(e.lits) == len(old(e.lits)) && e.asmSite == old(e.asmSite)
//lean:ensures e.pos == old(e.pos)+len(lits)+old(length) && e.nLits <= old(e.nLits)+len(lits) && (old(length) == 0 ==> e.rep == old(e.rep))
func (e *asmEncoder) emitLong(lits []byte, prev int, t byte, length int) {
	t = e.longStart(lits, prev, t)
	step, split, offset := e.longStep(length)
	cost := -(length + simdMaxLen - 1) / simdMaxLen
	//lean:invariant e != nil && options(*e) && counts(e.simdStreams, 1) && e.nTok < 32768 && len(e.lits) == len(old(e.lits)) && e.asmSite == old(e.asmSite)
	//lean:invariant 0 <= length && e.pos+length == old(e.pos)+len(lits)+old(length) && e.nLits <= old(e.nLits)+len(lits) && 0 < step && 0 < offset && (offset <= e.pos || old(length) == 0)
	//lean:invariant (e.rep <= e.pos || old(length) == 0 && e.rep <= 1) && (length == 0 ==> !split) && (split ==> e.rep <= step || step == simdMaxLong)
	//lean:invariant old(length) == 0 ==> length == 0 && e.rep == old(e.rep)
	//lean:decreases length
	for {
		n := e.longPart(t, length, step)
		length -= n
		cost++
		if e.nTok == simdChunkOps {
			e.endChunk()
		}
		if length == 0 {
			e.longEnd(split, offset, cost)
			return
		}
		t, step, split, cost = e.longNext(length, n, step, split, cost)
	}
}

//lean:requires e != nil && options(*e) && counts(e.simdStreams, 1) && e.nLL <= e.nTok && e.nEsc <= 2*e.nTok && e.nTok < 32768 && len(lits) <= 288 && e.pos <= 8388608
//lean:ensures e != nil && options(*e) && counts(e.simdStreams, 1) && len(e.lits) == len(old(e.lits)) && e.asmSite == old(e.asmSite)
//lean:ensures e.nTok == old(e.nTok) && e.rep == old(e.rep) && e.pos == old(e.pos)+len(lits) && e.nLits <= old(e.nLits)+len(lits)
func (e *asmEncoder) longStart(lits []byte, prev int, t byte) byte {
	if n := len(lits); n > 0 {
		t |= 2
		if n > simdMaxLen {
			e.esc[e.nEsc] = byte(n - simdMaxLen - 1)
			e.nEsc++
			n = simdMaxLen + 1
		}
		e.ll[e.nLL] = byte(n)
		e.nLL++
		if e.deltaDiv != 0 {
			e.deltaLits(lits, prev)
		} else {
			c := copy(e.lits[e.nLits:], lits)
			e.nLits += c
		}
		e.pos += len(lits)
	}
	return t
}

//lean:requires e != nil && options(*e) && counts(e.simdStreams, 1) && 0 <= length
//lean:ensures e != nil && options(*e) && counts(e.simdStreams, 1) && len(e.lits) == len(old(e.lits)) && e.asmSite == old(e.asmSite) && e.pos == old(e.pos) && e.rep == old(e.rep) && e.nLits == old(e.nLits) && e.nTok == old(e.nTok)
//lean:ensures 0 < step && offset == e.rep && (split ==> 0 < length && e.rep <= step)
func (e *asmEncoder) longStep(length int) (step int, split bool, offset int) {
	step, split, offset = simdMaxLen, false, e.rep
	switch {
	case length == 0 || e.rep >= e.splitBelow:
		if e.rep >= simdMaxLen {
			step = simdMaxLong
		}
	case e.budget && e.splitCost > simdSplitBudget(e.nTok-e.tok0):
		e.noOverlap, e.splitBelow = false, 0
	default:
		step, split = e.rep, true
	}
	return step, split, offset
}

//lean:requires e != nil && options(*e) && 0 <= length && 0 < step
//lean:ensures 0 <= result && result <= length && result <= step && result <= 288 && (0 < length ==> 0 < result) && (step <= 32 ==> result == length || result == step)
func (e *asmEncoder) longSize(length, step int) int {
	n := min(length, step, e.maxOp)
	if uint(n-simdMaxLen-1) < e.splitLen {
		n = min(n, simdMaxLen)
	}
	return n
}

//lean:requires e != nil && options(*e) && counts(e.simdStreams, 1) && e.nTok < 32768 && 0 <= length && 0 < step && e.pos <= 8388608 && length <= 8388608
//lean:ensures e != nil && options(*e) && counts(e.simdStreams, 0) && len(e.lits) == len(old(e.lits)) && e.asmSite == old(e.asmSite) && e.nTok == old(e.nTok)+1 && e.rep == old(e.rep) && e.nLits == old(e.nLits)
//lean:ensures 0 <= result && result <= length && result <= step && (0 < length ==> 0 < result) && (step <= 32 ==> result == length || result == step) && e.pos == old(e.pos)+result
func (e *asmEncoder) longPart(t byte, length, step int) int {
	n := e.longSize(length, step)
	if n > simdMaxLen {
		e.esc[e.nEsc] = byte(n - simdMaxLen - 1)
		e.nEsc++
		t |= (simdMaxLen + 1) << 2
	} else {
		t |= byte(n) << 2
		e.overlap = e.overlap || e.rep < n
	}
	e.tok[e.nTok] = t
	e.nTok++
	e.pos += n
	return n
}

//lean:requires e != nil && options(*e) && counts(e.simdStreams, 0) && e.nTok < 32768 && (e.rep <= e.pos || e.rep <= 1) && e.pos <= 8388608 && (split ==> 0 < offset && offset <= e.pos)
//lean:ensures e != nil && options(*e) && counts(e.simdStreams, 0) && e.nTok < 32768 && (e.rep <= e.pos || e.rep <= 1) && len(e.lits) == len(old(e.lits)) && e.asmSite == old(e.asmSite) && e.pos == old(e.pos) && e.nLits == old(e.nLits) && (!split ==> e.rep == old(e.rep))
func (e *asmEncoder) longEnd(split bool, offset, cost int) {
	if split {
		// The parsers continue from the offset of the match as the repeat offset, as without the split:
		// they find most matches of short runs by it. An operation of no bytes sets it, while the chunk
		// outputs more bytes than it has operations. Else the parsers take the multiple.
		if e.rep != offset && e.pos-e.chunkPos > e.nTok-e.tok0 {
			e.putOff(offset)
			e.rep = offset
			e.tok[e.nTok] = 0
			e.nTok++
			cost += 2
			if e.nTok == simdChunkOps {
				e.endChunk()
			}
		}
		e.splitCost += cost
	}
}

//lean:requires e != nil && options(*e) && counts(e.simdStreams, 0) && e.nTok < 32768 && e.rep+n <= e.pos && e.pos <= 8388608 && 0 <= n
//lean:requires 0 < length && 0 < step && (split ==> e.rep <= step || step == simdMaxLong) && (step <= simdMaxLen ==> n == step)
//lean:ensures e != nil && options(*e) && counts(e.simdStreams, 1) && e.nTok < 32768 && len(e.lits) == len(old(e.lits)) && e.asmSite == old(e.asmSite) && e.pos == old(e.pos) && e.nLits == old(e.nLits)
//lean:ensures e.rep <= e.pos && 0 < result1 && (result2 ==> e.rep <= result1 || result1 == simdMaxLong)
func (e *asmEncoder) longNext(length, n, step int, split bool, cost int) (byte, int, bool, int) {
	t := byte(1)
	switch {
	case split && step < length && n == step && (step < e.splitBelow || step < simdMaxLen && length > 2*simdMaxLen):
		// The output repeats every e.rep bytes, and now holds at least twice that, so twice the offset matches too.
		// A piece that EncoderSplitLong cut shorter than the offset doesn't; the next piece then can't overlap.
		// Below 32, a long rest goes on doubling past splitBelow, to operations of up to 288 bytes.
		e.rep *= 2
		e.putOff(e.rep)
		t, step = 0, e.rep
		cost++
		switch {
		case step < e.splitBelow:
		case step >= simdMaxLen:
			step = simdMaxLong
		case length <= 2*simdMaxLen:
			// The rest goes as without splits.
			step = simdMaxLen
		}
	case step == simdMaxLen && (simdLongRuns && length > 2*simdMaxLen || e.noOverlap && e.nTok == e.tok0 && e.rep < simdMaxLen):
		// The output now holds 32 bytes of the period, so the first multiple of it from 32 matches too,
		// in operations of up to 288 bytes. A chunk that the budget stopped splitting ended in the match,
		// and the next continues it so, as it splits.
		e.rep *= (simdMaxLen + e.rep - 1) / e.rep
		e.putOff(e.rep)
		t, step, split = 0, simdMaxLong, e.noOverlap
	}
	return t, step, split, cost
}

//lean:requires e != nil && options(*e) && counts(e.simdStreams, 0) && e.nTok < 32768 && 0 < offset && offset <= 8388608
//lean:ensures e != nil && options(*e) && counts(e.simdStreams, 1) && e.nLL <= e.nTok && e.nEsc <= 2*e.nTok && len(e.lits) == len(old(e.lits)) && e.asmSite == old(e.asmSite) && e.pos == old(e.pos) && e.rep == old(e.rep) && e.nLits == old(e.nLits) && e.nTok == old(e.nTok)
//lean:ensures e.splitBelow == old(e.splitBelow)
func (e *asmEncoder) putOff(offset int) {
	v, b := e.putOffset(offset)
	e.putBits(v, b)
}

//lean:requires e != nil && 0 < offset && offset <= 8388608 && 0 <= e.nOffc && e.nOffc <= 32768 && lenOffc(e.simdStreams)
//lean:ensures e != nil && onlyOffc(*e, *old(e)) && lenOffc(e.simdStreams) && e.nOffc == old(e.nOffc)+1 && 0 <= result1 && result1 <= 20 && fits(result0, result1)
func (e *asmEncoder) putOffset(offset int) (uint64, int) {
	// With the 8, offsets below 16 code as themselves without raw bits, and need no branch.
	b := bits.Len(uint(offset)|8) - 4
	e.offc[e.nOffc&(simdChunkOps-1)] = byte(8*b + offset>>b)
	e.nOffc++
	return uint64(offset & (1<<b - 1)), b
}

//lean:requires e != nil && 0 <= n && n <= 20 && fits(v, n) && 0 <= e.nacc && e.nacc < 32 && fits(e.acc, e.nacc) && 0 <= e.nRaw && e.nRaw <= 100000 && lenRaw(e.simdStreams)
//lean:ensures e != nil && onlyBits(*e, *old(e)) && lenRaw(e.simdStreams) && 0 <= e.nRaw && 8*e.nRaw+e.nacc == 8*old(e.nRaw)+old(e.nacc)+old(n)
//lean:ensures 0 <= e.nacc && e.nacc < 32 && fits(e.acc, e.nacc)
func (e *asmEncoder) putBits(v uint64, n int) {
	// Store and advance without a branch, since the stores come at an irregular pace.
	// e.raw has room, as the offsets of a chunk have at most 20 raw bits each.
	acc := e.acc | v<<(e.nacc&63)
	n += e.nacc
	i := e.nRaw & (simdRawSize - 1)
	e.raw[i], e.raw[i+1], e.raw[i+2], e.raw[i+3] = byte(acc), byte(acc>>8), byte(acc>>16), byte(acc>>24)
	k := n >> 5
	e.nRaw += k << 2
	e.acc, e.nacc = acc>>(k<<5&63), n&31
}

//lean:requires e != nil && options(*e) && counts(e.simdStreams, 0)
//lean:ensures e != nil && options(*e) && counts(e.simdStreams, 0) && e.nTok < 32768 && e.pos == old(e.pos) && e.rep == old(e.rep) && e.nLits == old(e.nLits) && len(e.lits) == len(old(e.lits)) && e.asmSite == old(e.asmSite)
func (e *asmEncoder) endChunk() {
	if e.big && e.tok0 == 0 && e.nTok == simdChunkOps {
		e.nTok, e.tok0, e.nLL, e.nOffc, e.nEsc, e.nRaw = 1, 1-simdChunkOps, 0, 0, 0, 0
		return
	}
	//lean:invariant e != nil && e.nacc < 32 && flushed(*e, *old(e))
	//lean:decreases e.nacc
	for ; e.nacc > 0; e.nacc -= 8 {
		e.raw[e.nRaw] = byte(e.acc)
		e.nRaw++
		e.acc >>= 8
	}
	e.acc, e.nacc = 0, 0
	inside(e.tokStart, e.nTok, len(e.tok))
	inside(0, e.nLL, len(e.ll))
	inside(0, e.nOffc, len(e.offc))
	inside(0, e.nEsc, len(e.esc))
	inside(0, e.nRaw, len(e.raw))
	e.nTok, e.tok0, e.nLL, e.nOffc, e.nEsc, e.nRaw, e.overlap, e.deltaShort = e.tokStart, e.tokStart, 0, 0, 0, 0, false, false
	e.splitCost, e.chunkPos = 0, e.pos
	if e.budget {
		e.noOverlap, e.splitBelow = true, simdMaxLen
	}
}

//lean:requires e != nil && opened(*e) && simdAsmBlock <= k && k <= simdAsmBetter && len(src) <= 8388608 && 0 <= e.pos && e.pos+8 <= len(content) && e.pos+dictTail <= len(src) && len(e.lits) == len(src)-e.pos && (asm ==> e != nil && options(*e) && counts(e.simdStreams, 0) && e.nTok < 32768 && (e.rep <= e.pos || e.rep <= 1) && 16 <= len(src) && len(src) <= 8388608 && e.pos <= len(src) && len(e.lits) <= len(src) && e.nLits+len(src) <= e.pos+len(e.lits))
//lean:ensures e != nil && (asm ==> e != nil && options(*e) && counts(e.simdStreams, 0))
func (e *asmEncoder) parseDictB(src []byte, k int, asm bool, content []byte) {
	c := dictBClassOf(len(src) - e.pos)
	l, dt, dts := dictBFastestSIMD, dictBTable(content, e.pos, dictBLong, dictBBits(e.pos)), []uint32(nil)
	if k == simdAsmBetter {
		l, dts = dictBBalancedSIMD, dictBTable(content, e.pos, dictBShort, dictBBits(e.pos))
	}
	if asm {
		t := dictBWords(l, c)
		e.runAsmB(src, k, c, t, dt, dts)
	} else {
		e.inGo()
	}
}

//lean:requires e != nil && opened(*e) && 0 <= k && k <= 2 && (k == 0 && atLevel(level, LevelSuperFastSIMD) || k == 1 && atLevel(level, LevelFastestSIMD) || k == 2 && atLevel(level, LevelBalancedSIMD)) && len(src) <= 8388608 && 0 <= e.pos && e.pos+8 <= len(content) && e.pos+dictTail <= len(src) && len(e.lits) == len(src)-e.pos && (asm ==> e != nil && options(*e) && counts(e.simdStreams, 0) && e.nTok < 32768 && (e.rep <= e.pos || e.rep <= 1) && 16 <= len(src) && len(src) <= 8388608 && e.pos <= len(src) && len(e.lits) <= len(src) && e.nLits+len(src) <= e.pos+len(e.lits))
//lean:ensures e != nil && (asm ==> e != nil && options(*e) && counts(e.simdStreams, 0))
func (e *asmEncoder) parseDict(src []byte, level, k int, asm bool, content []byte) {
	if dictSetupFor(level, len(src)-e.pos) == dictSetupB {
		e.parseDictB(src, k, asm, content)
		return
	}
	if len(src) <= 64<<10 {
		k += simdAsmFast64K
	}
	c := dictSIMDClasses[0][k]
	if asm {
		c = dictSIMDClasses[1][k]
	}
	if asm {
		t := dictTable(c, dictSetupFor(level, len(src)-e.pos), src, e.pos, content)
		e.runAsm(src, k, t)
	} else {
		e.inGo()
	}
}

//lean:requires e != nil && opened(*e) && (k == 0 && atLevel(level, LevelSuperFastSIMD) || k == 1 && atLevel(level, LevelFastestSIMD) || k == 2 && atLevel(level, LevelBalancedSIMD)) && (asm ==> k == 0 && e.keys == simdSuperFastKeys || k == 1 && e.keys == simdFastKeys || k == 2 && e.keys == simdBetterKeys)
//lean:requires 16 <= len(src) && len(src) <= 8388608 && 0 <= e.pos && e.pos <= len(src) && (e.pos > 0 ==> e.pos+8 <= len(content) && e.pos+dictTail <= len(src) && len(e.lits) == len(src)-e.pos) && (asm ==> e != nil && options(*e) && counts(e.simdStreams, 0) && e.nTok < 32768 && (e.rep <= e.pos || e.rep <= 1) && 16 <= len(src) && len(src) <= 8388608 && e.pos <= len(src) && len(e.lits) <= len(src) && e.nLits+len(src) <= e.pos+len(e.lits))
//lean:ensures e != nil && (asm ==> e != nil && options(*e) && counts(e.simdStreams, 0))
func (e *asmEncoder) parsePhrases(src []byte, level, k int, asm bool, content []byte) {
	asm = asm && (k == simdAsmFast && e.keys == simdSuperFastKeys || k == simdAsmBlock && e.keys == simdFastKeys ||
		k == simdAsmBetter && e.keys == simdBetterKeys)
	setup := dictSetupFor(level, len(src)-e.pos)
	if e.pos > 0 && setup == dictSetupB {
		e.parseDictB(src, k, asm, content)
		return
	}
	if e.pos == 0 {
		// Without content, src has no padding, which setup F reads past it to restore the tables. Setup A clears them.
		setup = dictSetupA
	}
	if len(src) <= 64<<10 {
		k += simdAsmFast64K
	}
	c := dictSIMDClasses[0][k]
	if asm {
		c = dictSIMDClasses[1][k]
	}
	if asm {
		t := dictTable(c, setup, src, e.pos, content)
		e.runAsm(src, k, t)
	} else {
		e.inGo()
	}
}

//lean:requires e != nil && options(*e) && counts(e.simdStreams, 1) && e.nLL <= e.nTok && e.nEsc <= 2*e.nTok && e.nTok < 32768 && 0 <= ll && ll <= 288
//lean:ensures e != nil && options(*e) && counts(e.simdStreams, 1) && len(e.lits) == len(old(e.lits)) && e.asmSite == old(e.asmSite) && e.nTok == old(e.nTok) && e.rep == old(e.rep) && e.pos == old(e.pos) && e.nLits == old(e.nLits) && e.nRaw == old(e.nRaw) && e.nacc == old(e.nacc)
func (e *asmEncoder) putLL(ll int) byte {
	// Operations with and without literals alternate unpredictably, so don't branch on it.
	n := min(ll, 1)
	e.ll[e.nLL&(simdChunkOps-1)] = byte(min(ll, simdMaxLen+1))
	e.nLL += n
	if ll > simdMaxLen {
		e.esc[e.nEsc&(2*simdChunkOps-1)] = byte(ll - simdMaxLen - 1)
		e.nEsc++
	}
	return byte(n) << 1
}

//lean:requires e != nil && options(*e) && counts(e.simdStreams, 1) && 8*e.nRaw+e.nacc <= 20*e.nTok+32 && e.nTok < 32768 && 0 <= idx && idx < 65535 && 0 <= length && length <= 8388608 && e.pos <= 8388608
//lean:ensures e != nil && options(*e) && counts(e.simdStreams, 0) && len(e.lits) == len(old(e.lits)) && e.asmSite == old(e.asmSite) && (result ==> e.nTok == 32768) && (!result ==> e.nTok < 32768) && e.rep == old(e.rep) && e.pos == old(e.pos)+length && e.nLits == old(e.nLits)
func (e *asmEncoder) putEntry(t byte, idx, length int) bool {
	b := bits.Len(uint(idx+1)) - 1
	e.putBits(uint64(idx+1-1<<b), b)
	e.tok[e.nTok&(simdChunkOps-1)] = t | byte(simdEntCode+b)<<2
	e.nTok++
	e.ents++
	e.pos += length
	return e.nTok == simdChunkOps
}

//lean:requires e != nil && options(*e) && counts(e.simdStreams, 1) && e.nLL <= e.nTok && e.nEsc <= 2*e.nTok && e.nTok < 32768 && len(lits) <= 288 && e.pos <= 8388608
//lean:ensures e != nil && options(*e) && counts(e.simdStreams, 1) && len(e.lits) == len(old(e.lits)) && e.asmSite == old(e.asmSite) && e.nTok == old(e.nTok) && e.rep == old(e.rep) && e.pos == old(e.pos)+len(lits) && e.nLits <= old(e.nLits)+len(lits) && e.nRaw == old(e.nRaw) && e.nacc == old(e.nacc)
func (e *asmEncoder) entryLits(lits []byte) byte {
	var t byte
	if len(lits) > 0 {
		t = e.putLL(len(lits))
		if e.deltaDiv != 0 {
			e.deltaLits(lits, e.rep)
		} else {
			c := copy(e.lits[e.nLits:], lits)
			e.nLits += c
		}
		e.pos += len(lits)
	}
	return t
}

//lean:requires e != nil && options(*e) && counts(e.simdStreams, 0) && e.nTok < 32768 && (e.rep <= e.pos || e.rep <= 1)
//lean:requires 0 <= idx && idx < 65535 && 0 < length && e.pos+len(lits)+length <= 8388608
//lean:ensures e != nil && options(*e) && counts(e.simdStreams, 0) && e.nTok < 32768 && (e.rep <= e.pos || e.rep <= 1) && len(e.lits) == len(old(e.lits)) && e.asmSite == old(e.asmSite)
//lean:ensures e.pos == old(e.pos)+len(old(lits))+length && e.nLits <= old(e.nLits)+len(old(lits))
func (e *asmEncoder) emitEntryLits(lits []byte, idx, length int) {
	if !e.oneLen(len(lits)) {
		//lean:invariant e != nil && options(*e) && counts(e.simdStreams, 0) && e.nTok < 32768 && (e.rep <= e.pos || e.rep <= 1) && e.rep == old(e.rep) && len(e.lits) == len(old(e.lits)) && e.asmSite == old(e.asmSite)
		//lean:invariant old(e.pos) <= e.pos && e.pos+len(lits) == old(e.pos)+len(old(lits)) && e.nLits-old(e.nLits) <= e.pos-old(e.pos)
		//lean:decreases len(lits)
		for !(len(lits) <= e.maxOp && uint(len(lits)-simdMaxLen-1) >= e.splitLen) {
			n := e.maxOp
			if uint(len(lits)-simdMaxLen-1) < e.splitLen {
				n = simdMaxLen
			}
			e.emitLong(lits[:n], e.rep, 1, 0)
			lits = lits[n:]
		}
	}
	t := e.entryLits(lits)
	if e.putEntry(t, idx, length) {
		e.endChunk()
	}
}

//lean:requires e != nil && opened(*e) && 0 <= k && k <= 5
//lean:ensures indexes(result0, result1, k)
func (e *asmEncoder) tabsFor(k int) (*phraseTab, *phraseTab) {
	var pb, pbs *phraseTab
	if e.keys != 0 {
		p := e.book
		switch k {
		case simdAsmFast, simdAsmFast64K:
			pb = p.tabFor(8, 13)
		case simdAsmBlock:
			pb = p.tabFor(6, 15)
		case simdAsmBlock64K:
			pb = p.tabFor(6, 14)
		case simdAsmBetter:
			pb, pbs = p.tabFor(7, 17), p.tabFor(4, 14)
		case simdAsmBetter64K:
			pb, pbs = p.tabFor(7, 16), p.tabFor(4, 13)
		}
	}
	return pb, pbs
}

//lean:requires e != nil && opened(*e) && simdAsmBlock <= k && k <= simdAsmBetter && 0 <= c && c <= 3
//lean:ensures indexesB(result0, result1, k, c)
func (e *asmEncoder) tabsForB(k, c int) (*phraseTab, *phraseTab) {
	var pb, pbs *phraseTab
	if e.keys != 0 {
		p := e.book
		if k == simdAsmBlock {
			cl := classB(dictBFastestSIMD, c)
			pb = p.tabFor(cl.hash, cl.bits[0])
		} else {
			cl := classB(dictBBalancedSIMD, c)
			pb, pbs = p.tabFor(cl.hash, cl.bits[0]), p.tabFor(4, cl.bits[1])
		}
	}
	return pb, pbs
}
