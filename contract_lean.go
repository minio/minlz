//go:build lean

package minlz

import (
	"encoding/binary"
	"slices"
)

// These name what the contracts in this package's comments say. Only go2lean, which reads the package with the tag lean, sees this file.

// space is how many bytes of memory a program has at most.
const space = 1 << 48

// buildable is that a search table can have 1<<tableSize entries and a hash of matchLen bytes.
//
//lean:def 8 ≤ tableSize.toNat ∧ tableSize.toNat ≤ 23 ∧ 1 ≤ matchLen.toNat ∧ matchLen.toNat ≤ 8
func buildable(tableSize, matchLen uint8) bool { return true }

// entries is 1<<tableSize.
//
//lean:def (2 : Int) ^ tableSize.toNat
func entries(tableSize uint8) int { return 1 << tableSize }

// marks is that every entry of t is 0 or 255, which packBits needs: Entries of proofs/Minlz/TCB/SearchTable.lean.
//
//lean:def ∀ i : Nat, i < t.data.size → t.data[i]! = 0 ∨ t.data[i]! = 255
func marks(t []byte) bool { return true }

// packed is that bit i of dst is set if entry i of src is: Bits of proofs/Minlz/TCB/SearchTable.lean.
//
//lean:def ∀ i : Nat, i < src.data.size → (dst.data[i / 8]!).toNat / 2 ^ (i % 8) % 2 = if src.data[i]! = 255 then 1 else 0
func packed(dst, src []byte) bool { return true }

// same is that b is unchanged.
//
//lean:def b = b0
func same(b, b0 []byte) bool { return true }

// slots is 1<<b.
//
//lean:def (2 : Int) ^ b.toNat
func slots(b uint8) int { return 1 << b }

// listed is that the first n entries of dir are pieces of at most 64 bytes of the first end bytes of the book, and that the others are empty.
//
//lean:def ∃ d, dir = some d ∧ d.data.size = 65536 ∧ (∀ e : Nat, e < n.toInt → (d.data[e]!).toNat % 2 ^ 24 + (d.data[e]!).toNat / 2 ^ 24 ≤ end_.toInt ∧ (d.data[e]!).toNat / 2 ^ 24 ≤ 64) ∧ ∀ e : Nat, n.toInt ≤ e → e < 65536 → d.data[e]! = 0
func listed(dir *[65536]uint32, n, end_ int) bool { return true }

// hashes is 1<<(64-shr).
//
//lean:def (2 : Int) ^ (64 - shr.toNat)
func hashes(shr uint8) int { return 1 << (64 - shr) }

// phrases is what the assembly needs of the parts of a phrase book: Phrases of proofs/Minlz/Phrases.lean, and that there is no entry 65535.
//
//lean:def ∃ d, dir = some d ∧ d.data.size = 65536 ∧ d.data[65535]! = 0 ∧ 0 ≤ count.toInt ∧ count.toInt ≤ 65535 ∧ ∀ e : Nat, e < 65536 → (d.data[e]!).toNat / 2 ^ 24 ≤ 64 ∧ (d.data[e]!).toNat % 2 ^ 24 + 64 ≤ buf.data.size
func phrases(buf []byte, dir *[65536]uint32, count int) bool { return true }

// buildThroughBytes has the statements of buildSearchTable that set the entries of table for a config without a prefix, through bt, which has a byte
// for each entry and may hold anything. It has them again, because a call would make buildSearchTable slower: proofs/check/check.py checks that
// they are the same.
//
//lean:requires c != nil && buildable(c.baseTableSize, c.matchLen) && len(blockData) < space
//lean:requires len(bt) == entries(c.baseTableSize) && 8*len(table) == len(bt)
//lean:ensures len(table) == len(old(table)) && same(blockData, old(blockData)) && same(overlap, old(overlap))
func (c *SearchTableConfig) buildThroughBytes(table, bt, blockData, overlap []byte) {
	nPositions := len(blockData)
	clear(bt)
	buildTableNoPrefixByte(bt, blockData, nPositions, c.baseTableSize, c.matchLen)
	// Handle overlap tail positions (few entries, use byte table).
	if len(overlap) > 0 {
		ml := int(c.matchLen)
		var tmp [16]byte
		start := max(0, len(blockData)-ml+1)
		//lean:invariant 0 <= pos && len(tmp) == 16 && len(bt) == entries(c.baseTableSize) && marks(bt)
		//lean:invariant same(blockData, old(blockData)) && same(overlap, old(overlap)) && len(table) == len(old(table))
		//lean:decreases len(blockData) - pos
		for pos := start; pos < len(blockData); pos++ {
			n := copy(tmp[:], blockData[pos:])
			copy(tmp[n:], overlap)
			h := hashValue(readLE64Pad(tmp[:ml]), c.baseTableSize, c.matchLen)
			store8(bt, int(h), 0xFF)
		}
	}
	packBits(table, bt)
}

// before is that the entries of the first i tables of c take off bytes.
//
//lean:def ∃ d, c = some d ∧ (i.toInt = 0 → off.toInt = 0) ∧ (i.toInt = 1 → (d.tabs.at! 0).bits ≠ 0 ∧ off.toInt = (if d.kind = 3 then 2 else 4) * 2 ^ (d.tabs.at! 0).bits.toNat)
func before(c *dictClass, i, off int) bool { return true }

// sized is that tab has the tables of c, with entries of 2 or 4 bytes, for the hashes of 4 to 8 bytes.
//
//lean:def ∃ d, c = some d ∧ d.tabs.size = 2 ∧ (d.kind = 3 ∨ d.kind = 4) ∧ (∀ t : dictTab, t = (d.tabs.at! 0) ∨ (t = (d.tabs.at! 1) ∧ t.bits ≠ 0) → 4 ≤ t.hash.toNat ∧ t.hash.toNat ≤ 8 ∧ 8 ≤ t.bits.toNat ∧ t.bits.toNat ≤ 17) ∧ (tab.size : Int) = (if d.kind = 3 then 2 else 4) * (2 ^ (d.tabs.at! 0).bits.toNat + if (d.tabs.at! 1).bits = 0 then 0 else 2 ^ (d.tabs.at! 1).bits.toNat)
func sized(c *dictClass, tab []byte) bool { return true }

// written is that every entry of t, the tables of c, is that of t0 or below to.
//
//lean:def ∃ d, c = some d ∧ t.data.size = t0.data.size ∧ let w := if d.kind = 3 then 2 else 4; let e := fun (s : Slice UInt8) (i : Nat) => Binary.leValue ((List.range w).map fun j => s.at! (w * i + j)); ∀ i : Nat, w * (i + 1) ≤ t.data.size → e t i = e t0 i ∨ (e t i : Int) < to.toInt
func written(c *dictClass, t, t0 []byte, to int) bool { return true }

// shaped is what sized says of c alone.
//
//lean:def ∃ d, c = some d ∧ d.tabs.size = 2 ∧ (d.kind = 3 ∨ d.kind = 4) ∧ (∀ t : dictTab, t = (d.tabs.at! 0) ∨ (t = (d.tabs.at! 1) ∧ t.bits ≠ 0) → 4 ≤ t.hash.toNat ∧ t.hash.toNat ≤ 8 ∧ 8 ≤ t.bits.toNat ∧ t.bits.toNat ≤ 17)
func shaped(c *dictClass) bool { return true }

// whole is that size is that of the tables of c.
//
//lean:def ∃ d, c = some d ∧ size.toInt = (if d.kind = 3 then 2 else 4) * (2 ^ (d.tabs.at! 0).bits.toNat + if (d.tabs.at! 1).bits = 0 then 0 else 2 ^ (d.tabs.at! 1).bits.toNat)
func whole(c *dictClass, size int) bool { return true }

// placed is that every entry of t, the tables of c, is 0 or a position below n, as an encoder needs: Given in proofs/Minlz/Encode/Abi.lean.
//
//lean:def ∃ d, c = some d ∧ let w := if d.kind = 3 then 2 else 4; ∀ i : Nat, w * (i + 1) ≤ t.data.size → (Binary.leValue ((List.range w).map fun j => t.at! (w * i + j)) : Int) < max n.toInt 1
func placed(c *dictClass, t []byte, n int) bool { return true }

// behind is that every entry of t is 0 or a position below n: Table of proofs/Minlz/Encode/Abi.lean.
//
//lean:def ∀ i : Nat, i < t.data.size → ((t.data[i]!).toNat : Int) < max n.toInt 1
func behind(t []uint32, n int) bool { return true }

// insertBytes is insert for the tables of an assembly encoder. It, size, masterBytes, prepareBytes and dictBTable have the statements of insert, alloc,
// dictMaster, dictPrepare and dictBContent in encode.go. proofs/check/check.py makes them from those by a list of substitutions, and fails if they differ.
// What a person has to check is that the substitutions mean the same:
//   - An assembly encoder has its tables in w.b, one after the other, and kind is dictB16 or dictB32. So the other kinds are left out, tab is w.b, clear
//     and load are clear and copy of it, and alloc makes it with as many bytes as size says.
//   - insert goes on to the next table by tab = tab[n:]. Here tab stays, and off is how many bytes are cut from it.
//   - The class, the content and the master tables are arguments. Once and Pool are left out.
//
//lean:requires 0 <= from && to+7 <= len(buf) && sized(c, tab)
//lean:ensures written(c, tab, old(tab), to) && same(buf, old(buf))
func (c *dictClass) insertBytes(tab, buf []byte, from, to int) {
	off := 0
	//lean:invariant 0 <= i && i <= 2 && same(buf, old(buf)) && written(c, tab, old(tab), to) && (i < 2 ==> before(c, i, off))
	for i := range c.tabs {
		t := c.tabs[i]
		if t.bits == 0 {
			break
		}
		h := newDictHasher(t.hash, t.bits)
		if c.kind == dictB16 {
			//lean:invariant from <= p && written(c, tab, old(tab), to)
			//lean:decreases to - p
			for p := from; p < to; p++ {
				x := off + 2*h.at(buf, p)
				binary.LittleEndian.PutUint16(tab[x:], uint16(p))
			}
			off += 2 << t.bits
		} else {
			//lean:invariant from <= p && written(c, tab, old(tab), to)
			//lean:decreases to - p
			for p := from; p < to; p++ {
				x := off + 4*h.at(buf, p)
				binary.LittleEndian.PutUint32(tab[x:], uint32(p))
			}
			off += 4 << t.bits
		}
	}
}

// size is how many bytes alloc makes for the tables of an assembly encoder.
//
//lean:requires shaped(c)
//lean:ensures whole(c, result)
func (c *dictClass) size() int {
	size := 0
	//lean:invariant 0 <= i && i <= 2 && (i < 2 ==> before(c, i, size)) && (i == 2 ==> whole(c, size))
	for i := range c.tabs {
		t := c.tabs[i]
		if t.bits == 0 {
			return size
		}
		switch c.kind {
		case dictB16:
			size += 2 << t.bits
		case dictB32:
			size += 4 << t.bits
		}
	}
	return size
}

// masterBytes is dictMaster for content: tables with the positions that hash only its bytes.
//
//lean:requires shaped(c)
//lean:ensures sized(c, result) && forall n int :: n == len(content) ==> placed(c, result, n)
func (c *dictClass) masterBytes(content []byte) []byte {
	tab := make([]byte, c.size())
	c.insertBytes(tab, content, 0, len(content)-dictTail)
	return tab
}

// prepareBytes is dictPrepare: it makes tab hold the content before s0 in buf, as setup says. master is what masterBytes returned for the content.
// Unless setup replaces what is in tab, that has to be zeros or positions before s0 already.
//
//lean:requires sized(c, tab) && sized(c, master) && placed(c, master, s0) && 0 <= s0 && s0+dictTail <= len(buf)
//lean:requires (zero || setup != dictSetupA && setup != dictSetupB && setup != dictSetupC) ==> placed(c, tab, s0)
//lean:ensures sized(c, tab) && placed(c, tab, s0) && same(buf, old(buf)) && same(master, old(master))
func (c *dictClass) prepareBytes(setup int, tab []byte, zero bool, master, buf []byte, s0 int) {
	switch {
	case setup == dictSetupC:
		if !zero {
			clear(tab)
		}
		c.insertBytes(tab, buf, 0, s0-dictTail)
	// Encoders without setup B use A.
	case setup == dictSetupA || setup == dictSetupB || zero:
		copy(tab, master)
	}
	c.insertBytes(tab, buf, max(0, s0-dictTail), s0)
}

// dictBTable makes the table of dictBContent, with 1<<bits entries for content, which has n bytes and at least 8 of padding.
//
//lean:requires 4 <= hash && hash <= 8 && 8 <= bits && bits <= 16 && 0 <= n && n+8 <= len(content)
//lean:ensures len(result) == slots(bits) && behind(result, n)
func dictBTable(content []byte, n int, hash, bits uint8) []uint32 {
	tab := make([]uint32, 1<<bits)
	h := newDictHasher(hash, bits)
	// Each position hashes bytes of the content only. The loads reach into the padding after it.
	//lean:invariant 0 <= p && p <= n && len(tab) == slots(bits) && behind(tab, n)
	//lean:decreases n - p
	for p := 0; p+int(hash) <= n; p++ {
		tab[h.at(content, p)] = uint32(p)
	}
	return tab
}

// tabBefore is that every entry of the table of parser k is 0 or a position before p+n: Before of proofs/Minlz/Simd/Encode/Abi.lean.
//
//lean:def let w := if k.toInt < 3 then 4 else 2; ∀ i : Nat, w * i + w ≤ tab.data.size → (Binary.leValue ((List.range w).map fun j => tab.data[w * i + j]!) : Int) < max (p.toInt + n.toInt) 1
func tabBefore(tab []byte, k, p, n int) bool { return true }

// tabSize is how many bytes the table of parser k has.
//
//lean:def match k.toInt with | 0 => 32768 | 1 => 131072 | 2 => 589824 | 3 => 16384 | 4 => 32768 | _ => 147456
func tabSize(k int) int { return 0 }

// wordsSize is how many entries the tables of parser k have for blocks of class c, with the tables of a dictionary.
//
//lean:def match k.toInt, c.toInt with | 1, 0 => 512 | 1, 1 => 1024 | 1, 2 => 4096 | 1, _ => 8192 | _, 0 => 4608 | _, 1 => 10240 | _, 2 => 36864 | _, _ => 73728
func wordsSize(k, c int) int { return 0 }

// wordsBefore is that every entry of t is 0 or a position before p+n, as tabBefore says of bytes.
//
//lean:def ∀ i : Nat, i < t.data.size → ((t.data[i]!).toNat : Int) < max (p.toInt + n.toInt) 1
func wordsBefore(t []uint32, p, n int) bool { return true }

// These are for the tables of a block with a dictionary: parseDict and parseDictB have the statements of the methods of simdEncoder, dictTable those of
// dictRun and dictPrepare, and dictBWords those of dictBRun, but for what follows, which a person has to check:
//   - What these functions call with the tables comes after them, and Put and restore are left out: nothing uses the tables after that.
//   - The tables that a dictionary makes once, dictMaster and dictBContent, are made again for each block. e.pos is len(e.dict.content), as reset sets it.
//   - content is d.content with the 8 bytes of padding behind it.

// classOf is &dictClasses[c]. go2lean has no model of a table that a function literal makes. TestDictParserClasses checks that the classes are what classed says.
//
//lean:trusted
//lean:requires asmClass(c)
//lean:ensures shaped(result) && classed(c, result)
func classOf(c int) *dictClass { return nil }

// asmClass is that c is in dictSIMDClasses[1].
//
//lean:def c.toInt ∈ [8, 14, 21, 31, 32, 33]
func asmClass(c int) bool { return true }

// classed is that the class c has the entries and the size that the parser needs that takes it.
//
//lean:def ∃ d, cl = some d ∧ ∀ k : Nat, k < 6 → c.toInt = [8, 14, 21, 31, 32, 33][k]! → d.kind = (if k < 3 then 4 else 3) ∧ (if d.kind = 3 then 2 else 4) * ((2 : Int) ^ (d.tabs.at! 0).bits.toNat + if (d.tabs.at! 1).bits = 0 then 0 else 2 ^ (d.tabs.at! 1).bits.toNat) = tabSize (Int64.ofNat k)
func classed(c int, cl *dictClass) bool { return true }

// loaded is that t is a table for the parser that takes class c, with positions below n.
//
//lean:def ∀ k : Nat, k < 6 → c.toInt = [8, 14, 21, 31, 32, 33][k]! → (t.data.size : Int) = tabSize (Int64.ofNat k) ∧ tabBefore t (Int64.ofNat k) n 0
func loaded(c int, t []byte, n int) bool { return true }

// pooled is what dictRun takes from the pool of class cl, where only dictRun puts tables.
//
//lean:trusted
//lean:ensures ok ==> sized(cl, t)
func pooled(cl *dictClass) (t []byte, ok bool) { return nil, false }

// wordsOf is how many entries the tables of blocks of class c have at level l of dictBClasses: wordsSize for its parser.
//
//lean:def wordsSize (l - 2) c
func wordsOf(l, c int) int { return 0 }

// classB is dictBClasses[l][c]. go2lean has no model of the table, because the Go encoders get pointers into it. TestDictParserClasses checks that the class is what halves and keysB say.
//
//lean:trusted
//lean:requires dictBFastestSIMD <= l && l <= dictBBalancedSIMD && 0 <= c && c <= 3
//lean:ensures halves(result.bits, l, c) && keysB(result, l, c)
func classB(l, c int) dictBClass { return dictBClass{} }

// keysB is that the tables of phrases for cl have the bits that indexesB says.
//
//lean:def 4 ≤ cl.hash.toNat ∧ cl.hash.toNat ≤ 8 ∧ [(cl.bits.at! 0).toNat, (cl.bits.at! 1).toNat] = (match l.toInt, c.toInt with | 3, 0 => [9, 0] | 3, 1 => [10, 0] | 3, 2 => [12, 0] | 3, _ => [13, 0] | _, 0 => [12, 9] | _, 1 => [13, 11] | _, 2 => [15, 12] | _, _ => [16, 13])
func keysB(cl dictBClass, l, c int) bool { return true }

// halves is that b has the bits of one table or two with as many entries as wordsOf says.
//
//lean:def b.size = 2 ∧ (b.at! 0).toNat < 32 ∧ (b.at! 1).toNat < 32 ∧ ((2 ^ (b.at! 0).toNat + if (b.at! 1).toNat = 0 then 0 else 2 ^ (b.at! 1).toNat : Nat) : Int) = wordsOf l c
func halves(b [2]uint8, l, c int) bool { return true }

// atLevel is that level is l, with or without delta literals.
//
//lean:def level = l ∨ level.toInt = l.toInt + 256
func atLevel(level, l int) bool { return true }

// pooledB is what dictBRun takes from its pool, where only dictBRun puts tables.
//
//lean:trusted
//lean:ensures ok ==> len(t) == wordsOf(l, c)
func pooledB(l, c int) (t []uint32, ok bool) { return nil, false }

//lean:requires asmClass(c) && (setup == dictSetupA || setup == dictSetupB) && 0 <= s0 && s0 <= len(content) && s0+dictTail <= len(buf)
//lean:ensures loaded(c, result, s0)
func dictTable(c, setup int, buf []byte, s0 int, content []byte) []byte {
	cl := classOf(c)
	w, ok := pooled(cl)
	zero := !ok
	if zero {
		w = make([]byte, cl.size())
	}
	cl.prepareBytes(setup, w, zero, cl.masterBytes(content[:s0]), buf, s0)
	return w
}

//lean:requires dictBFastestSIMD <= l && l <= dictBBalancedSIMD && 0 <= c && c <= 3
//lean:ensures len(result) == wordsOf(l, c) && wordsBefore(result, 0, 0)
func dictBWords(l, c int) []uint32 {
	w, ok := pooledB(l, c)
	if !ok {
		b := classB(l, c).bits
		n := 1 << b[0]
		if b[1] > 0 {
			n += 1 << b[1]
		}
		w = make([]uint32, n)
	} else {
		clear(w)
	}
	return w
}

// keyedOk is that each table of p that has been made has as many entries as its bits say.
//
//lean:def ∃ d, p = some d ∧ d.keyed.data.size = 5 ∧ ∀ h : Nat, h < 5 → (d.keyed.data[h]!).data.size = 10 ∧ ∀ b : Nat, b < 10 → (((d.keyed.data[h]!).data[b]!).once.done = true → (((d.keyed.data[h]!).data[b]!).t.t.data.size : Int) = 2 ^ (b + 8))
func keyedOk(p *dictPhrases) bool { return true }

// fresh is that k.once has not run a function yet.
//
//lean:def (k.getD default).once.done = false
func fresh(k *phraseKeyed) bool { return true }

// unmade is whether fresh(k). A program can't ask that of a Once.
//
//lean:trusted
//lean:ensures result == fresh(k)
func unmade(k *phraseKeyed) bool { return true }

// keyTabCopy is keyTab, which proofs/check/check.py makes it from. go2lean does not read a function that sets something outside it, so the one that Once
// runs the first time is in an if here, before Once runs an empty one. This returns how many entries the table has, and leaves out the pointers to dir and buf.
//
//lean:requires keyedOk(p) && bookOk(p) && 4 <= hash && hash <= 8 && 8 <= bits && bits <= 17
//lean:ensures keyedOk(p) && result == slots(bits)
func (p *dictPhrases) keyTabCopy(hash, bits uint8) int {
	if unmade(&p.keyed[hash-4][bits-8]) {
		p.keyed[hash-4][bits-8].t = phraseTab{t: newPhraseSlots(p.buf, p.dir, p.count, hash, bits)}
	}
	p.keyed[hash-4][bits-8].once.Do(func() {})
	return len(p.keyed[hash-4][bits-8].t.t)
}

// parseCopy is what parseDict makes of the content and of the first repeat offset. proofs/check/check.py makes it and sectionCopy from parseDict by a
// list of substitutions, and fails if they differ. What a person has to check is that the substitutions mean the same:
//   - The fields of the Dict that it makes are variables here, and an error is the result false. The comment, the tables and the phrase book are not kept.
//   - section, which cuts a part off rest, is a function here, and returns what is left. It copies that, as go2lean asks: nothing here writes to it.
//   - The end is left out: it checks the comment, the tables and the phrase book, and changes neither the content nor the offset. check.py also fails if anything
//     else in this package sets these two fields.
//
//lean:ensures good ==> len(content) <= MaxDictContentSize && 1 <= repeat && (repeat <= len(content) || repeat == 1)
func parseCopy(b []byte) (content []byte, repeat int, good bool) {
	// The smallest dictionary is the ID, the flags and the single byte of an empty content.
	if len(b) < dictIDSize+2 {
		return nil, 0, false
	}
	flags, rest := b[dictIDSize], b[dictIDSize+1:]
	bare, id := b, binary.LittleEndian.Uint64(b)
	repeat = 1
	var ok bool
	if flags&dictFlagComment != 0 {
		if rest, ok = sectionCopy(rest); !ok {
			return nil, 0, false
		}
		flags &^= dictFlagComment
		bare = slices.Concat(b[:dictIDSize], []byte{flags}, rest)
	}
	if hashCopy(bare[dictIDSize:]) != id {
		return nil, 0, false
	}
	if flags&^(dictFlagRepeat|dictFlagTables|dictFlagPhrases) != 0 {
		return nil, 0, false
	}
	pos := -1
	if flags&dictFlagRepeat != 0 {
		v, n := uvarintOf(rest)
		if n <= 0 || v >= MaxDictContentSize {
			return nil, 0, false
		}
		pos, rest = int(v), rest[n:]
	}
	if flags&dictFlagTables != 0 {
		if rest, ok = sectionCopy(rest); !ok {
			return nil, 0, false
		}
	}
	if flags&dictFlagPhrases != 0 {
		if rest, ok = sectionCopy(rest); !ok {
			return nil, 0, false
		}
	}
	if content, ok = blockCopy(rest, MaxDictContentSize); !ok {
		return nil, 0, false
	}
	if pos >= 0 {
		if pos >= len(content) {
			return nil, 0, false
		}
		repeat = len(content) - pos
	}
	return content, repeat, true
}

// sectionCopy is section in parseDict. left is what is behind the section.
//
//lean:ensures len(left) <= len(rest)
func sectionCopy(rest []byte) (left []byte, ok bool) {
	v, n := uvarintOf(rest)
	if n <= 0 || v > uint64(len(rest)-n) {
		return nil, false
	}
	_ = rest[n : n+int(v)]
	return slices.Clone(rest[n+int(v):]), true
}

// uvarintOf is binary.Uvarint: it returns the value and how many bytes it has, which is 0 or less if it is not valid.
//
//lean:trusted
//lean:ensures n <= len(b)
func uvarintOf(b []byte) (v uint64, n int) { return 0, 0 }

// hashCopy stands for xxh3.Hash: a proof does not know the value.
//
//lean:trusted
func hashCopy(b []byte) uint64 { return 0 }

// blockCopy is what dictSectionBlock says of the size of what it returns. ok is that it returns no error.
//
//lean:trusted
//lean:ensures ok ==> len(out) <= limit
func blockCopy(b []byte, limit int) (out []byte, ok bool) { return nil, false }

// offBits is how many raw bits an offset symbol has: symbols 16 to 175 have (s+16)/8 - 3.
//
//lean:def if 16 ≤ s.toNat ∧ s.toNat ≤ 175 then ((s.toNat + 16) / 8 - 3 : Nat) else 0
func offBits(s byte) int { return 0 }

// litsIn is how many of the first i tokens of s have literals.
//
//lean:def (((List.range i.toInt.toNat).countP fun k => (s.data[k]!).toNat / 2 % 2 = 1 : Nat) : Int)
func litsIn(s []byte, i int) int { return 0 }

// offsIn is how many of the first i tokens of s have an offset of their own.
//
//lean:def (((List.range i.toInt.toNat).countP fun k => (s.data[k]!).toNat % 2 = 0 ∧ (s.data[k]!).toNat < 136 : Nat) : Int)
func offsIn(s []byte, i int) int { return 0 }

// escsIn is how many of the first i tokens of s have an escape for the match.
//
//lean:def (((List.range i.toInt.toNat).countP fun k => (s.data[k]!).toNat / 4 = 33 : Nat) : Int)
func escsIn(s []byte, i int) int { return 0 }

// entsIn is how many of the first i tokens of s copy an entry of a phrase book.
//
//lean:def (((List.range i.toInt.toNat).countP fun k => 136 ≤ (s.data[k]!).toNat : Nat) : Int)
func entsIn(s []byte, i int) int { return 0 }

// matchIn is how many bytes the match lengths of the first i tokens of s add up to, without escapes and entries.
//
//lean:def ((((List.range i.toInt.toNat).map fun k => if (s.data[k]!).toNat < 136 then (s.data[k]!).toNat / 4 else 0).sum : Nat) : Int)
func matchIn(s []byte, i int) int { return 0 }

// entBitsIn is how many raw bits the entry numbers of the first i tokens of s have.
//
//lean:def ((((List.range i.toInt.toNat).map fun k => if 136 ≤ (s.data[k]!).toNat then (s.data[k]!).toNat / 4 - 34 else 0).sum : Nat) : Int)
func entBitsIn(s []byte, i int) int { return 0 }

// longIn is how many of the first i literal lengths in s have an escape.
//
//lean:def (((List.range i.toInt.toNat).countP fun k => 32 < (s.data[k]!).toNat : Nat) : Int)
func longIn(s []byte, i int) int { return 0 }

// sumIn is what the first i bytes of s add up to.
//
//lean:def ((((List.range i.toInt.toNat).map fun k => (s.data[k]!).toNat).sum : Nat) : Int)
func sumIn(s []byte, i int) int { return 0 }

// symBitsIn is how many raw bits the first i offset symbols of s have.
//
//lean:def ((List.range i.toInt.toNat).map fun k => offBits (s.data[k]!)).sum
func symBitsIn(s []byte, i int) int { return 0 }

// tokens is that the tokens of s are valid. Those from 136 on copy an entry of a phrase book.
//
//lean:def ∀ k : Nat, k < s.data.size → (s.data[k]!).toNat ≤ 199 ∧ (136 ≤ (s.data[k]!).toNat → (s.data[k]!).toNat % 2 = 0)
func tokens(s []byte) bool { return true }

// matches is that the tokens of s are valid and copy no entries.
//
//lean:def ∀ k : Nat, k < s.data.size → (s.data[k]!).toNat < 136
func matches(s []byte) bool { return true }

// lengths is that the first n literal lengths in s are valid.
//
//lean:def ∀ k : Nat, (k : Int) < n.toInt → 1 ≤ (s.data[k]!).toNat ∧ (s.data[k]!).toNat ≤ 33
func lengths(s []byte, n int) bool { return true }

// symbols is that the first n offset symbols in s are valid.
//
//lean:def ∀ k : Nat, (k : Int) < n.toInt → 1 ≤ (s.data[k]!).toNat ∧ (s.data[k]!).toNat ≤ 175
func symbols(s []byte, n int) bool { return true }

// litsTo is how many of the first i operations of c have literals.
//
//lean:def match c with | some d => litsIn d.tok i | none => 0
func litsTo(c *simdChunk, i int) int { return 0 }

// offsTo is how many of the first i operations of c have an offset of their own.
//
//lean:def match c with | some d => offsIn d.tok i | none => 0
func offsTo(c *simdChunk, i int) int { return 0 }

// escsTo is how many lengths of the first i operations of c have an escape.
//
//lean:def match c with | some d => escsIn d.tok i + (((List.range (litsIn d.tok i).toNat).countP fun k => 32 < (d.ll.data[k]!).toNat : Nat) : Int) | none => 0
func escsTo(c *simdChunk, i int) int { return 0 }

// bitsTo is how many raw bits the first i operations of c use.
//
//lean:def match c with | some d => ((List.range (offsIn d.tok i).toNat).map fun k => offBits (d.offc.data[k]!)).sum + entBitsIn d.tok i | none => 0
func bitsTo(c *simdChunk, i int) int { return 0 }

// lenTo is how many bytes the first i operations of c output besides entries.
//
//lean:def match c with | some d => matchIn d.tok i + ((((List.range (litsIn d.tok i).toNat).map fun k => (d.ll.data[k]!).toNat).sum + ((List.range (escsTo c i).toNat).map fun k => (d.esc.data[k]!).toNat).sum : Nat) : Int) | none => 0
func lenTo(c *simdChunk, i int) int { return 0 }

// readTo is how many literals the first i operations of c read.
//
//lean:def match c with | some d => ((((List.range i.toInt.toNat).map fun k => if (d.tok.data[k]!).toNat / 2 % 2 = 1 then (let l := (d.ll.data[(litsTo c (Int64.ofNat k)).toNat]!).toNat; if 32 < l then l + (d.esc.data[(escsTo c (Int64.ofNat k)).toNat]!).toNat else l) else 0).sum : Nat) : Int) | none => 0
func readTo(c *simdChunk, i int) int { return 0 }

// counted is that the streams of c have as many values as the operations use, and that the counts of c say so. The bits leave out those of entries.
//
//lean:def ∃ d, c = some d ∧ let n := Int64.ofNat d.tok.data.size; d.nLL.toInt = litsTo c n ∧ d.nOff.toInt = offsTo c n ∧ d.nEsc.toInt = escsTo c n ∧ d.bits.toInt = bitsTo c n - entBitsIn d.tok n ∧ litsTo c n ≤ d.ll.data.size ∧ offsTo c n ≤ d.offc.data.size ∧ escsTo c n ≤ d.esc.data.size
func counted(c *simdChunk) bool { return true }

// valid is that the values that the operations of c use are valid: Good of proofs/Minlz/TCB/SimdDict.lean.
//
//lean:def ∃ d, c = some d ∧ tokens d.tok ∧ lengths d.ll d.nLL ∧ symbols d.offc d.nOff
func valid(c *simdChunk) bool { return true }

// plain is that no operation of c copies an entry.
//
//lean:def ∃ d, c = some d ∧ «matches» d.tok
func plain(c *simdChunk) bool { return true }

// tallied is that the counts that the simdCount functions leave are right for all four streams: Counted of proofs/Minlz/TCB/Count.lean.
//
//lean:def ∃ d, c = some d ∧ let n := Int64.ofNat d.tok.data.size; «matches» d.tok ∧ lengths d.ll d.cLit ∧ symbols d.offc d.cOff ∧ d.cOut.toInt = matchIn d.tok n ∧ d.cLit.toInt = litsIn d.tok n ∧ d.cOff.toInt = offsIn d.tok n ∧ d.cEsc.toInt = escsIn d.tok n + longIn d.ll d.cLit ∧ d.cLLEsc.toInt = longIn d.ll d.cLit ∧ d.cSumLL.toInt = sumIn d.ll d.cLit ∧ d.cSumEsc.toInt = sumIn d.esc d.cEsc ∧ d.cBits.toInt = symBitsIn d.offc d.cOff
func tallied(c *simdChunk) bool { return true }

// at is that cur has the positions in the streams after the first k operations of c.
//
//lean:def cur.data.size = 4 ∧ (cur.data[0]!).toInt = litsTo c k ∧ (cur.data[1]!).toInt = offsTo c k ∧ (cur.data[2]!).toInt = escsTo c k ∧ (cur.data[3]!).toInt = bitsTo c k
func at(c *simdChunk, k int, cur [4]int) bool { return true }

// lenAll is how many bytes all operations of c output besides entries.
//
//lean:def match c with | some d => lenTo c (Int64.ofNat d.tok.data.size) | none => 0
func lenAll(c *simdChunk) int { return 0 }

// entsTo is how many of the first i operations of c copy an entry.
//
//lean:def match c with | some d => entsIn d.tok i | none => 0
func entsTo(c *simdChunk, i int) int { return 0 }

// padded is that 8 bytes can be read after what the operations of c use of each stream but tok, whose slice ends with its values.
//
//lean:def ∃ d, c = some d ∧ d.nLL.toInt + 8 ≤ d.ll.data.size ∧ d.nOff.toInt + 8 ≤ d.offc.data.size ∧ d.nEsc.toInt + 8 ≤ d.esc.data.size ∧ bitsTo c (Int64.ofNat d.tok.data.size) / 8 + 8 ≤ d.raw.data.size
func padded(c *simdChunk) bool { return true }

// kept is that c is unchanged.
//
//lean:def c = c0
func kept(c, c0 *simdChunk) bool { return true }

// recut is that c is c0 but for cut.
//
//lean:def ∃ d d0, c = some d ∧ c0 = some d0 ∧ d = { d0 with cut := d.cut }
func recut(c, c0 *simdChunk) bool { return true }

// lastOk is that st has a repeat offset that the loops take: 1 or more, and below 1<<32.
//
//lean:def ∃ s, st = some s ∧ s.data.size = 4 ∧ 1 ≤ (s.data[2]!).toInt ∧ (s.data[2]!).toInt < 4294967296
func lastOk(st *[4]int) bool { return true }

// four is that st has four values, which go2lean doesn't know of an array that a function leaves.
//
//lean:def ∃ s, st = some s ∧ s.data.size = 4
func four(st *[4]int) bool { return true }

// moved is what operations k to n of c, none of which copies an entry, make of the positions in st0.
//
//lean:def ∃ s s0, st = some s ∧ st0 = some s0 ∧ (s.data[0]!).toInt = (s0.data[0]!).toInt + lenTo c n - lenTo c k ∧ (s.data[1]!).toInt = (s0.data[1]!).toInt + readTo c n - readTo c k
func moved(st, st0 *[4]int, c *simdChunk, k, n int) bool { return true }

// readAll is how many literals all operations of c read.
//
//lean:def match c with | some d => readTo c (Int64.ofNat d.tok.data.size) | none => 0
func readAll(c *simdChunk) int { return 0 }

// movedAll is what all operations of c, none of which copies an entry, make of the positions in st0.
//
//lean:def ∃ s s0, st = some s ∧ st0 = some s0 ∧ (s.data[0]!).toInt = (s0.data[0]!).toInt + lenAll c ∧ (s.data[1]!).toInt = (s0.data[1]!).toInt + readAll c
func movedAll(st, st0 *[4]int, c *simdChunk) bool { return true }

// movedEnt is moved with entries, which have up to 64 bytes each.
//
//lean:def ∃ s s0, st = some s ∧ st0 = some s0 ∧ (s0.data[0]!).toInt + lenTo c n - lenTo c k ≤ (s.data[0]!).toInt ∧ (s.data[0]!).toInt ≤ (s0.data[0]!).toInt + lenTo c n - lenTo c k + 64 * (entsTo c n - entsTo c k) ∧ (s.data[1]!).toInt = (s0.data[1]!).toInt + readTo c n - readTo c k
func movedEnt(st, st0 *[4]int, c *simdChunk, k, n int) bool { return true }

// ranTok is what simdCountTok makes of the chunk c0: Done of proofs/Minlz/Simd/Count/Record.lean.
//
//lean:def ∃ d d0, c = some d ∧ c0 = some d0 ∧ d = { d0 with cOut := d.cOut, cLit := d.cLit, cOff := d.cOff, cEsc := d.cEsc, counted := d.counted } ∧ let n := Int64.ofNat d.tok.data.size; d.counted = 0 ∨ d.counted = 1 ∧ «matches» d.tok ∧ d.cOut.toInt = matchIn d.tok n ∧ d.cLit.toInt = litsIn d.tok n ∧ d.cOff.toInt = offsIn d.tok n ∧ d.cEsc.toInt = escsIn d.tok n
func ranTok(c, c0 *simdChunk) bool { return true }

// ranLL is what simdCountLL makes of the chunk c0.
//
//lean:def ∃ d d0, c = some d ∧ c0 = some d0 ∧ d = { d0 with cEsc := d.cEsc, cLLEsc := d.cLLEsc, cSumLL := d.cSumLL, counted := d.counted } ∧ (d.counted = 0 ∨ d.counted = 3 ∧ d0.counted = 1 ∧ lengths d.ll d.cLit ∧ d.cSumLL.toInt = sumIn d.ll d.cLit ∧ d.cLLEsc.toInt = longIn d.ll d.cLit ∧ d.cEsc = d0.cEsc + d.cLLEsc)
func ranLL(c, c0 *simdChunk) bool { return true }

// ranOffc is what simdCountOffc makes of the chunk c0.
//
//lean:def ∃ d d0, c = some d ∧ c0 = some d0 ∧ d = { d0 with cBits := d.cBits, counted := d.counted } ∧ (d.counted = 0 ∨ d.counted = 7 ∧ d0.counted = 3 ∧ symbols d.offc d.cOff ∧ d.cBits.toInt = symBitsIn d.offc d.cOff)
func ranOffc(c, c0 *simdChunk) bool { return true }

// ranEsc is what simdCountEsc makes of the chunk c0.
//
//lean:def ∃ d d0, c = some d ∧ c0 = some d0 ∧ d = { d0 with cSumEsc := d.cSumEsc, counted := d.counted } ∧ (d0.counted = 7 → 0 ≤ d.cEsc.toInt → d.cEsc.toInt ≤ d.esc.data.size → d.counted = 15 ∧ d.cSumEsc.toInt = sumIn d.esc d.cEsc)
func ranEsc(c, c0 *simdChunk) bool { return true }

// entsAll is how many operations of c copy an entry.
//
//lean:def match c with | some d => entsTo c (Int64.ofNat d.tok.data.size) | none => 0
func entsAll(c *simdChunk) int { return 0 }

// movedEntAll is movedEnt for all operations of c.
//
//lean:def ∃ s s0, st = some s ∧ st0 = some s0 ∧ (s0.data[0]!).toInt + lenAll c ≤ (s.data[0]!).toInt ∧ (s.data[0]!).toInt ≤ (s0.data[0]!).toInt + lenAll c + 64 * entsAll c ∧ (s.data[1]!).toInt = (s0.data[1]!).toInt + readAll c
func movedEntAll(st, st0 *[4]int, c *simdChunk) bool { return true }

// tokCounts is that these are the counts of the tokens of s, besides entries.
//
//lean:def let n := Int64.ofNat s.data.size; out.toInt = matchIn s n ∧ nLit.toInt = litsIn s n ∧ nOff.toInt = offsIn s n ∧ nEsc.toInt = escsIn s n
func tokCounts(s []byte, out, nLit, nOff, nEsc int) bool { return true }

// entCounts is that these are the numbers of entries that the tokens of s copy, and of the bits of their numbers.
//
//lean:def let n := Int64.ofNat s.data.size; nEnt.toInt = entsIn s n ∧ bits.toInt = entBitsIn s n
func entCounts(s []byte, nEnt, bits int) bool { return true }

// llCounts is that these are the sum of the literal lengths in s, and how many have an escape. Those of the escapes themselves may be any bytes.
//
//lean:def let n := Int64.ofNat s.data.size; sum.toInt = sumIn s n ∧ (ok = true → lengths s n ∧ nEsc.toInt = longIn s n) ∧ (lengths s n → ok = true)
func llCounts(s []byte, sum, nEsc int, ok bool) bool { return true }

// offCounts is that n is the number of raw bits of the symbols of s, if they are valid.
//
//lean:def let k := Int64.ofNat s.data.size; (ok = true → symbols s k ∧ n.toInt = symBitsIn s k) ∧ (symbols s k → ok = true)
func offCounts(s []byte, n int, ok bool) bool { return true }

// booked is that the parts of the phrase book are as the assembly needs them, or that no operation of c copies an entry.
//
//lean:def match book with | some b => phrases b.buf b.dir b.count | none => plain c
func booked(book *dictPhrases, c *simdChunk) bool { return true }

// bookOk is that the parts of a phrase book, if there is one, are as the assembly needs them.
//
//lean:def match book with | some b => phrases b.buf b.dir b.count | none => True
func bookOk(book *dictPhrases) bool { return true }

// keptBook is that the phrase book is unchanged.
//
//lean:def book = book0
func keptBook(book, book0 *dictPhrases) bool { return true }

// within is that the operations k to n of c, from the position in st on, end at least 64 bytes before the end of the output, which is in a and b, however long their entries are.
//
//lean:def ((st.getD default).data[0]!).toInt + lenTo c n - lenTo c k + 64 * (entsTo c n - entsTo c k) + 64 ≤ a.data.size + b.data.size
func within(c *simdChunk, st *[4]int, k, n int, a, b []byte) bool { return true }

// offFilled is that the first s entries of simdOffTab have the number of raw bits in the top byte.
//
//lean:def tab.data.size = 256 ∧ ∀ i : Nat, i < s.toInt.toNat → (((tab.data[i]!).toNat / 2 ^ 24 : Nat) : Int) = offBits (UInt8.ofNat i)
func offFilled(tab [256]uint32, s int) bool { return true }

// recounted is that c is c0 but for the counts.
//
//lean:def ∃ d d0, c = some d ∧ c0 = some d0 ∧ d = { d0 with bits := d.bits, cOut := d.cOut, cLit := d.cLit, cOff := d.cOff, cEsc := d.cEsc, cLLEsc := d.cLLEsc, cSumLL := d.cSumLL, cSumEsc := d.cSumEsc, cBits := d.cBits, counted := d.counted }
func recounted(c, c0 *simdChunk) bool { return true }

// tallyTok, tallyLL and tallyOff are what tallied says after one, two and three of the simdCount functions.
//
//lean:def ∃ d, c = some d ∧ let n := Int64.ofNat d.tok.data.size; d.counted = 1 ∧ «matches» d.tok ∧ d.cOut.toInt = matchIn d.tok n ∧ d.cLit.toInt = litsIn d.tok n ∧ d.cOff.toInt = offsIn d.tok n ∧ d.cEsc.toInt = escsIn d.tok n
func tallyTok(c *simdChunk) bool { return true }

//lean:def ∃ d, c = some d ∧ let n := Int64.ofNat d.tok.data.size; d.counted = 3 ∧ «matches» d.tok ∧ d.cOut.toInt = matchIn d.tok n ∧ d.cLit.toInt = litsIn d.tok n ∧ d.cOff.toInt = offsIn d.tok n ∧ lengths d.ll d.cLit ∧ d.cEsc.toInt = escsIn d.tok n + longIn d.ll d.cLit ∧ d.cLLEsc.toInt = longIn d.ll d.cLit ∧ d.cSumLL.toInt = sumIn d.ll d.cLit
func tallyLL(c *simdChunk) bool { return true }

//lean:def ∃ d, c = some d ∧ let n := Int64.ofNat d.tok.data.size; d.counted = 7 ∧ «matches» d.tok ∧ d.cOut.toInt = matchIn d.tok n ∧ d.cLit.toInt = litsIn d.tok n ∧ d.cOff.toInt = offsIn d.tok n ∧ lengths d.ll d.cLit ∧ d.cEsc.toInt = escsIn d.tok n + longIn d.ll d.cLit ∧ d.cLLEsc.toInt = longIn d.ll d.cLit ∧ d.cSumLL.toInt = sumIn d.ll d.cLit ∧ symbols d.offc d.cOff ∧ d.cBits.toInt = symBitsIn d.offc d.cOff
func tallyOff(c *simdChunk) bool { return true }

// opsCopy has the statements of (*simdDecoder).ops, but takes the parts of the decoder that they use one by one: go2lean can't follow the
// streams, which are parts of the decoder that the chunk points to while other methods of the decoder run. proofs/check/check.py makes this
// copy from ops by a list of substitutions, and fails if they differ. What a person has to check is that the substitutions mean the same:
//   - Each stream is new memory here. stream gives a part of s.tok, s.ll, s.offc or s.esc, or of body, where another stream can begin right
//     behind it. So ops must not write to a stream: no proof would show what that changes.
//   - Nothing writes body or the dictionary while the chunks run, and dst shares memory with neither.
//   - The hash only reads dst.
//   - The six functions after it have parts of ops, unchanged but for the names of their arguments and results.
//   - loadable does nothing: it stands for what the loops need of the bytes after the tokens.
//
//lean:requires lastOk(st) && len(cont)+len(dst) <= 1<<40 && len(body) <= 1<<40 && 0 <= end && end < len(body) && 1 <= limit && limit <= simdMaxChunk
//lean:requires (ent != nil ==> dict) && bookOk(ent) && simdPad <= len(dst)
//lean:requires 0 <= size && size <= 1<<40 && st[0] == len(cont)+len(dst)-size && len(cont) <= st[0] && st[1] == 0 && st[3] == 0 && (st[0] == 0 ==> dst[0] == 0)
//lean:ensures st != nil && len(dst) == len(old(dst))
func opsCopy(dst, body, cont []byte, ent *dictPhrases, dict bool, end, limit, size int, st *[4]int) bool {
	nLits := 0
	t, n := rvarintCopy(end)
	if n == 0 || t > uint64(end-n) {
		return false
	}
	r := readerCopy{recs: int(t), end: end - n - int(t), size: len(body)}
	// Position p is dst[p-o].
	o := len(cont)
	//lean:invariant st != nil && len(dst) == len(old(dst)) && same(cont, old(cont)) && keptBook(ent, old(ent)) && 0 <= nLits && nLits <= size
	//lean:invariant lastOk(st) && st[3] == 0 && len(cont) <= st[0] && st[0] <= len(cont)+len(dst) && 0 <= st[1] && st[1]+len(cont)+len(dst)-size <= st[0] && (st[0] == 0 ==> dst[0] == 0)
	//lean:invariant 0 <= r.pos && r.pos <= r.end && 0 <= r.recs && r.end+r.recs+2 <= r.size && r.size == len(body)
	//lean:decreases r.recs
	for i := 0; r.recs > 0; i++ {
		var c simdChunk
		r1, room, nTok, nEnt, out, sumLL, sumEsc, nLLEsc, exact, ok := chunkCopy(&c, r, i, ent, dict, limit, st[0], o+len(dst))
		r = r1
		if !ok {
			return false
		}
		// Each literal escape adds at most 255; the escapes of long matches can add far more.
		need := sumLL + min(sumEsc, 255*nLLEsc)
		if st[1]+need > nLits {
			if nLits, ok = fillCopy(nLits, size); !ok {
				return false
			}
		}
		lits, at := chunkLitsCopy(st[1], st[1]+need, size)
		loadable(room, nTok)
		if !runCopy(&c, dst, cont, lits, ent, exact, o, at, nLits, out, nEnt, st) {
			return false
		}
	}
	return r.pos == r.end
}

// The next six functions are parts of ops, with the same statements.
//
//lean:requires c != nil && 0 <= r.pos && r.pos <= r.end && 0 < r.recs && r.end+r.recs+2 <= r.size && r.size <= 1<<40 && 1 <= limit && limit <= simdMaxChunk && 0 <= d && d <= end && end <= 1<<40
//lean:ensures c != nil && (good ==> q.size == r.size && q.end == r.end && r.pos <= q.pos && q.pos <= q.end && 0 <= q.recs && q.recs < r.recs)
//lean:ensures good ==> counted(c) && valid(c) && padded(c) && (c.counted == 15 ==> tallied(c)) && total == lenAll(c) && ents == entsAll(c) && (ent == nil ==> ents == 0) && d+total <= end
//lean:ensures good ==> n == len(c.tok) && 0 < n && n <= simdMaxChunk && n+8 <= has && (first ==> dict && d == 0) && (!first && d == 0 ==> litsTo(c, 1) == 1)
//lean:ensures good ==> 0 <= readAll(c) && readAll(c) <= sum+extra && readAll(c) <= sum+255*long && 0 <= sum && 0 <= extra && 0 <= long && long <= 2*simdMaxChunk && sum <= 1<<26 && extra <= 1<<26 && sum+extra <= total
func chunkCopy(c *simdChunk, r readerCopy, i int, ent *dictPhrases, dict bool, limit, d, end int) (q readerCopy, has, n, ents, total, sum, extra, long int, first, good bool) {
	flags := recCopy(i)
	r.recs--
	if flags&0xf0 != 0 || i == simdMaxChunks {
		return r, 0, 0, 0, 0, 0, 0, 0, false, false
	}
	*c = simdChunk{delta: flags&1 != 0, flat: flags&2 != 0}
	r1, tok, nTok, _, ok := streamCopy(r, simdTok, 1, limit)
	r = r1
	room := len(tok)
	if !ok {
		return r, 0, 0, 0, 0, 0, 0, 0, false, false
	}
	c.tok = tok[:nTok]
	counts, out, nLit, nOff, nEsc, nEnt, entBits, ok := tokensCopy(c, ent)
	// Only blocks with a dictionary may start with an operation without literals (SPEC_DICT.md 2.1).
	// Without content, the kernels' stores past such operations at position 0 could overwrite the 0 there
	// that the delta references of a later operation at position 0 read, so the chunk runs exactly.
	exact := d == 0 && c.tok[0]&2 == 0
	if !ok || exact && !dict {
		return r, 0, 0, 0, 0, 0, 0, 0, false, false
	}
	if r, c.ll, c.nLL, _, ok = streamCopy(r, simdLL, nLit, nLit); !ok {
		return r, 0, 0, 0, 0, 0, 0, 0, false, false
	}
	sumLL, nLLEsc, ok := lengthsCopy(c, counts, nLit)
	if !ok {
		return r, 0, 0, 0, 0, 0, 0, 0, false, false
	}
	if r, c.offc, c.nOff, _, ok = streamCopy(r, simdOffc, nOff, nOff); !ok {
		return r, 0, 0, 0, 0, 0, 0, 0, false, false
	}
	ok = symbolsCopy(c, counts, nOff)
	if !ok {
		return r, 0, 0, 0, 0, 0, 0, 0, false, false
	}
	nEsc += nLLEsc
	if r, c.esc, c.nEsc, _, ok = streamCopy(r, simdEsc, nEsc, nEsc); !ok {
		return r, 0, 0, 0, 0, 0, 0, 0, false, false
	}
	// Escapes may be any value, so only their sum is used.
	sumEsc := escapesCopy(c, counts, nEsc)
	out += sumLL + sumEsc
	e, m := uvarintCopy(r.recs)
	// Entry numbers are raw bits too. Entries only add output, so out is exact without them (SPEC_DICT.md 2.4).
	nb := (c.bits + entBits + 7) / 8
	if m <= 0 || e != uint64(nb)<<3 || nb > r.end-r.pos || d+out > end || out < len(c.tok) && nEnt == 0 {
		return r, 0, 0, 0, 0, 0, 0, 0, false, false
	}
	r.recs -= m
	c.raw = rawCopy(r.pos, r.size)
	r.pos += nb
	return r, room, nTok, nEnt, out, sumLL, sumEsc, nLLEsc, exact, true
}

//lean:requires c != nil && lastOk(st) && counted(c) && valid(c) && padded(c) && (c.counted == 15 ==> tallied(c)) && bookOk(ent) && (ent == nil ==> nEnt == 0)
//lean:requires 0 < len(c.tok) && len(c.tok) <= simdMaxChunk && out == lenAll(c) && nEnt == entsAll(c) && o == len(cont) && o <= st[0] && st[0]+out <= o+len(dst) && len(cont)+len(dst) <= 1<<40 && simdPad <= len(dst)
//lean:requires st[3] == 0 && 0 <= at && at <= st[1] && st[1] <= 1<<40 && st[1]-at+readAll(c)+simdPad <= len(lits) && (st[0] == 0 ==> dst[0] == 0) && (exact ==> st[0] == 0) && (!exact && st[0] == 0 ==> litsTo(c, 1) == 1)
//lean:ensures len(dst) == len(old(dst)) && same(cont, old(cont)) && keptBook(ent, old(ent)) && st != nil
//lean:ensures result ==> lastOk(st) && st[3] == 0 && old(st[0]) < st[0] && st[0] <= o+len(dst) && old(st[1]) <= st[1] && st[1] <= nLits && st[1]-old(st[1]) <= st[0]-old(st[0])
func runCopy(c *simdChunk, dst, cont, lits []byte, ent *dictPhrases, exact bool, o, at, nLits, out, nEnt int, st *[4]int) bool {
	d := st[0]
	st[1] -= at
	switch {
	case nEnt > 0 || o > 0:
		c.runEnt(dst, cont, lits, ent, out, nEnt, st)
	case exact:
		simdExecExact(dst, lits, c, 0, len(c.tok), [4]int{}, st)
	default:
		c.run(dst, lits, out, st)
	}
	st[1] += at
	// Chunks only use more literals than are decoded once the literal blocks run out.
	// Only now is the output of a chunk with entries known.
	if st[3] != 0 || st[1] > nLits || st[0]-d < len(c.tok) {
		return false
	}
	hashed(dst[d-o : st[0]-o])
	return true
}

//lean:requires c != nil && c.counted == 0 && len(c.tok) <= simdMaxChunk
//lean:ensures recounted(c, old(c)) && (counts ==> ent == nil) && (!counts ==> c.counted == 0)
//lean:ensures ok ==> tokens(c.tok) && (ent == nil ==> matches(c.tok)) && tokCounts(c.tok, out, nLit, nOff, nEsc) && entCounts(c.tok, nEnt, entBits) && (counts ==> tallyTok(c))
func tokensCopy(c *simdChunk, ent *dictPhrases) (counts bool, out, nLit, nOff, nEsc, nEnt, entBits int, ok bool) {
	counts = ent == nil && simdCounts()
	if ent != nil {
		// Tokens above 135 copy entries, which only blocks of type 4 have.
		out, nLit, nOff, nEsc, nEnt, entBits, ok = simdEntStats(c.tok)
	} else {
		if counts {
			simdCountTok(c)
			out, nLit, nOff, nEsc, ok = c.cOut, c.cLit, c.cOff, c.cEsc, c.counted&1 != 0
		} else {
			out, nLit, nOff, nEsc, ok = simdTokStats(c.tok)
		}
	}
	return counts, out, nLit, nOff, nEsc, nEnt, entBits, ok
}

//lean:requires c != nil && 0 <= nLit && nLit <= len(c.ll) && nLit <= 2*simdMaxChunk && len(c.tok) <= simdMaxChunk && (counts ==> tallyTok(c) && c.cLit == nLit) && (!counts ==> c.counted == 0)
//lean:ensures recounted(c, old(c)) && (!counts ==> c.counted == 0)
//lean:ensures ok ==> lengths(c.ll, nLit) && sumLL == sumIn(c.ll, nLit) && nLLEsc == longIn(c.ll, nLit) && (counts ==> tallyLL(c))
func lengthsCopy(c *simdChunk, counts bool, nLit int) (sumLL, nLLEsc int, ok bool) {
	if counts {
		simdCountLL(c)
		sumLL, nLLEsc, ok = c.cSumLL, c.cLLEsc, c.counted&2 != 0
	} else {
		sumLL, nLLEsc, ok = simdLLStats(c.ll[:nLit])
	}
	return sumLL, nLLEsc, ok
}

//lean:requires c != nil && 0 <= nOff && nOff <= len(c.offc) && nOff <= simdMaxChunk && (counts ==> tallyLL(c) && c.cOff == nOff) && (!counts ==> c.counted == 0)
//lean:ensures recounted(c, old(c)) && (!counts ==> c.counted == 0)
//lean:ensures ok ==> symbols(c.offc, nOff) && c.bits == symBitsIn(c.offc, nOff) && (counts ==> tallyOff(c))
func symbolsCopy(c *simdChunk, counts bool, nOff int) (ok bool) {
	if counts {
		simdCountOffc(c)
		c.bits, ok = c.cBits, c.counted&4 != 0
	} else {
		c.bits, ok = simdOffStats(c.offc[:nOff])
	}
	return ok
}

//lean:requires c != nil && 0 <= nEsc && nEsc <= len(c.esc) && nEsc <= 2*simdMaxChunk && (counts ==> tallyOff(c) && c.cEsc == nEsc) && (!counts ==> c.counted == 0)
//lean:ensures recounted(c, old(c)) && (!counts ==> c.counted == 0) && c.bits == old(c.bits) && sumEsc == sumIn(c.esc, nEsc) && (counts ==> tallied(c))
func escapesCopy(c *simdChunk, counts bool, nEsc int) (sumEsc int) {
	if counts {
		simdCountEsc(c)
		sumEsc = c.cSumEsc
	} else {
		sumEsc, _, _ = simdLLStats(c.esc[:nEsc])
	}
	return sumEsc
}

// readerCopy is simdReader with sizes in place of slices: recs is how many bytes of the records are left, and size is the size of the body.
type readerCopy struct{ recs, pos, end, size int }

// streamCopy is what (*simdDecoder).stream says of the reader and of the values that it returns.
//
//lean:trusted
//lean:requires 0 <= r.recs && 0 <= r.pos && r.pos <= r.end && r.end <= r.size && r.size <= space && 0 <= lo && lo <= hi && hi <= 2*simdMaxChunk
//lean:ensures r1.size == r.size && r1.end == r.end && r.pos <= r1.pos && r1.pos <= r.end && 0 <= r1.recs && r1.recs <= r.recs
//lean:ensures ok ==> lo <= n && n <= hi && r1.recs < r.recs && len(v) <= space && (n+simdPad <= len(v) || n+r.size-r.end <= len(v))
func streamCopy(r readerCopy, k, lo, hi int) (r1 readerCopy, v []byte, n int, stored, ok bool) {
	return r, make([]byte, hi), 0, false, false
}

// recCopy is a byte of the records.
//
//lean:trusted
func recCopy(i int) byte { return byte(i) }

// uvarintCopy is binary.Uvarint of n bytes: it returns the value and how many bytes it has, which is 0 or less if it is not valid.
//
//lean:trusted
//lean:requires 0 <= n
//lean:ensures m <= n
func uvarintCopy(n int) (v uint64, m int) { return 0, 0 }

// rvarintCopy is rvarint of n bytes.
//
//lean:trusted
//lean:requires 0 <= n
//lean:ensures 0 <= m && m <= n
func rvarintCopy(n int) (v uint64, m int) { return 0, 0 }

// rawCopy is the part of a body of n bytes from pos on.
//
//lean:trusted
//lean:requires 0 <= pos && pos <= n
//lean:ensures len(raw) == n-pos
func rawCopy(pos, n int) (raw []byte) { return make([]byte, n-pos) }

// fillCopy is what (*simdDecoder).fill says of the number of literals.
//
//lean:trusted
//lean:requires 0 <= nLits && nLits <= size
//lean:ensures 0 <= n && n <= size
func fillCopy(nLits, size int) (n int, ok bool) { return nLits, false }

// chunkLitsCopy is what (*simdDecoder).chunkLits says of the literals from a to b and simdPad bytes more.
//
//lean:trusted
//lean:requires 0 <= a && a <= b && b <= size
//lean:ensures 0 <= at && at <= a && b-at+simdPad <= len(lits)
func chunkLitsCopy(a, b, size int) (lits []byte, at int) { return make([]byte, b+simdPad), 0 }

// loadable is that a stream with room for so many bytes has 8 after its first n, which the loops read. c.tok doesn't have those bytes.
//
//lean:requires 0 <= n && n+8 <= room
func loadable(room, n int) {}

// hashed stands for the hash of the output, whose bounds have to be right.
func hashed(b []byte) {}
