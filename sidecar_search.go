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
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"math/bits"
	"runtime"
)

// blockTableEntry is one search table associated with a block.
type blockTableEntry struct {
	cfg        SearchTableConfig
	reductions uint8
	table      []byte
}

// maxSidecarBatchSpan caps the main-stream span one coalesced ReadAt may cover,
// excluding the last block.
const maxSidecarBatchSpan = 16 << 20

// minSidecarReadPiece is the smallest piece a batch read is split into, so
// blocks can be decoded while the rest of the batch is still being read.
const minSidecarReadPiece = 4 << 20

// maxScanMatches bounds the match offsets a concurrent block scan stores, so
// dense matches cannot take unbounded memory. Dispatch scans for the rest.
const maxScanMatches = 4096

// pendingDecode is one batched decode-and-search entry.
type pendingDecode struct {
	ref    remoteRef
	tables []blockTableEntry
	// tableNoMatch is true when the table proved the pattern absent from
	// this block but we still decode it to satisfy a boundary check from
	// the previous block. In that case prevBlock is cleared after this
	// block so a single false positive doesn't cascade into the next.
	tableNoMatch bool
	// lead is the lead of the skipped block before this one (SidecarSearcher.lead).
	lead int
}

// SidecarSearcher searches a main MinLZ data stream (via io.ReaderAt) using
// search indexes from a sidecar stream (via io.Reader). Adjacent must-read
// blocks are coalesced into a single ReadAt call to minimise I/O.
type SidecarSearcher struct {
	main    io.ReaderAt
	sidecar io.Reader

	// Per-stream config(s); multiple configs are supported.
	streamInfos []SearchTableConfig
	infoCB      func(SearchTableConfig)
	cstDec      *cstDecoder

	// Tables accumulated between 0x45/0x46 chunks and the next 0x47.
	pending []blockTableEntry
	// tableBufs[i] is the reusable backing storage for pending[i].table.
	// Reused across blocks so each new table can be copied into existing
	// scratch instead of allocating a fresh slice.
	tableBufs [][]byte

	// At most one block can be deferred at a time (per SPEC_SEARCH B.4).
	// When set, sideDeferred holds the block reference whose decision is
	// postponed until the next block's table arrives; sideDeferredHashes
	// is the set of absent later-window hashes from the deferred block's
	// own table that the next-block table must contain for a boundary
	// match to remain possible.
	sideDeferred       *remoteRef
	sideDeferredHashes []uint32
	sideDeferredCfg    SearchTableConfig // of the deferred block's table
	sideDeferredLead   int               // patternLead of the deferred block's table: lead if it is skipped

	// Search state.
	prevBlock []byte // decoded previous block (nil if not yet decoded / skipped)
	prevBuf   decBuf // the buffer of prevBlock
	prevLazy  *lazyMainBlock
	// lead is set while prevLazy holds a block skipped on its table: the number
	// of pattern bytes before the first prefix of that table (patternLead). A
	// match can start that many bytes before the end of the skipped block, so the
	// next block decides whether it must be decoded after all (lookBack).
	lead     int
	deferred []deferredMatch // pending ErrSearchForward re-dispatches, in stream order
	// tailBuf holds the last len(pattern)-1 bytes of the current contiguous run
	// of decoded blocks (mirrors BlockSearcher.tailBuf). It lets the boundary
	// scan and the skip/defer guards see a match that straddles 3+ blocks — e.g.
	// across a short Flush block shorter than len(pattern)-1 — where prevBlock
	// alone is too short. tailOff is its stream offset; bbuf is reused scratch.
	// Reset whenever a block is skipped or deferred (contiguity break).
	tailBuf []byte
	tailOff int64
	bbuf    []byte

	// tailRescue is set when the most recently processed block was skipped only
	// because its (prefix) search table was all-zero. Sound for blocks with
	// forward overlap, but a stream's final block is tabled without it (SPEC
	// §B.4.3), so a prefix in its last bytes may be unindexed. If that block
	// turns out to be the stream's last (end-of-stream reached with this set) it
	// is fetched and scanned instead of skipped. Cleared as each block is processed.
	tailRescue    bool
	tailRescueRef remoteRef // location of the held-back block in the main stream
	tailRescueOff int64     // stream offset where it starts

	// skippedOff is the main-stream offset of a skipped block not yet counted
	// in CompBytesSkipped, or -1. The sidecar has no compressed sizes, so it is
	// counted from the offset of the block after it.
	skippedOff int64

	// Options.
	bail         bool
	ignoreCRC    bool
	collectStats bool
	maxBlock     int         // per-stream effective cap = min(maxBlockCfg, stream's declared max)
	maxBlockCfg  int         // configured ceiling, set once at construction
	simd         bool        // the sidecar identifier allows SIMD chunks in the main stream
	concurrency  int         // blocks decoded and scanned concurrently
	bufs         chan decBuf // decoded blocks for reuse
	// dict is the dictionary of the stream, from the main stream's dictionary chunk that the sidecar references,
	// once wantDict is cleared: an identifier with the dictionary flag sets it until that reference (SPEC_DICT.md 3.5).
	dict     *Dict
	wantDict bool
	dicts    streamDicts

	// Cumulative state during a single Search call.
	blockStart   int64 // uncompressed offset where the next block begins
	blockMatches int
	stats        SearchStats
	// searchWindows is the pattern's matchLen-windows, enumerated once when the
	// first usable table is seen; per-table presence is tallied into
	// stats.Windows. Only populated under collectStats. winCfg is the layout
	// they were enumerated for; tallying stops if a later table's config differs
	// (mixing layouts — e.g. a multi-config sidecar — would mislabel the counts).
	searchWindows []windowSpec
	winInit       bool
	winCfg        SearchTableConfig

	// Sidecar reader scratch + buffers used between blocks.
	scratch    []byte
	tmp        [16]byte
	sideMaxBlk int

	err error
}

// lazyMainBlock holds the location of a skipped block in the main stream.
// The actual fetch+decode is deferred to lazyBlock.decode() once the user
// calls SearchResult.PrevBlock().
type lazyMainBlock struct {
	main       io.ReaderAt
	offset     int64
	uncompSize int
	ignoreCRC  bool
	maxBlock   int
	simd       bool
	dict       *Dict
	deferred   bool // the deferred block: counted in BlocksDeferredSkipped if it is skipped
}

// NewSidecarSearcher creates a searcher reading the sidecar sequentially
// from sidecar and the main data stream via main. main must support
// concurrent ReadAt calls (per io.ReaderAt's contract).
func NewSidecarSearcher(main io.ReaderAt, sidecar io.Reader, opts ...BlockSearchOption) *SidecarSearcher {
	s := &SidecarSearcher{
		main:     main,
		sidecar:  sidecar,
		maxBlock: maxBlockSize,
	}
	// Re-use BlockSearchOption by adapting a temporary BlockSearcher.
	tmp := &BlockSearcher{maxBlock: maxBlockSize, concurrency: runtime.GOMAXPROCS(0)}
	for _, opt := range opts {
		if err := opt(tmp); err != nil {
			s.err = err
			return s
		}
	}
	s.bail = tmp.bail
	s.ignoreCRC = tmp.ignoreCRC
	s.collectStats = tmp.collectStats
	s.infoCB = tmp.infoCallback
	s.maxBlock = tmp.maxBlock
	s.maxBlockCfg = s.maxBlock
	s.concurrency = tmp.concurrency
	s.dicts = tmp.dicts
	// Blocks in flight, plus prevBlock and a deferred match.
	s.bufs = make(chan decBuf, s.concurrency+2)
	return s
}

// copyPendingTable copies table into s.tableBufs[len(s.pending)] (growing on
// demand) and returns the copy. Reusing per-position buffers across blocks
// avoids the per-block allocation that "append([]byte(nil), table...)" would
// incur. Safe because pending tables only need to live until the next 0x47
// chunk is consumed — by the time the next batch of tables starts arriving,
// the prior batch's slot in tableBufs is no longer referenced.
func (s *SidecarSearcher) copyPendingTable(table []byte) []byte {
	i := len(s.pending)
	for i >= len(s.tableBufs) {
		s.tableBufs = append(s.tableBufs, nil)
	}
	buf := s.tableBufs[i]
	if cap(buf) < len(table) {
		buf = make([]byte, len(table))
	} else {
		buf = buf[:len(table)]
	}
	copy(buf, table)
	s.tableBufs[i] = buf
	return buf
}

// Stats returns search statistics accumulated during the last Search call.
func (s *SidecarSearcher) Stats() SearchStats {
	return s.stats
}

// Search iterates blocks referenced by the sidecar, decoding only those
// whose search tables do not prove the pattern absent, and calls fn for
// each pattern occurrence.
func (s *SidecarSearcher) Search(pattern []byte, fn func(SearchResult) error) error {
	if s.err != nil {
		return s.err
	}
	if len(pattern) == 0 {
		return errors.New("minlz: empty search pattern")
	}
	// The sidecar is read once: after an error, a later search would read on from where this one stopped.
	s.err = s.search(pattern, fn)
	return s.err
}

func (s *SidecarSearcher) search(pattern []byte, fn func(SearchResult) error) error {
	// Reset state for a fresh search.
	s.stats = SearchStats{}
	s.deferred = nil
	s.prevBlock = nil
	s.prevLazy = nil
	s.lead = 0
	s.tailBuf = s.tailBuf[:0]
	s.tailRescue = false
	s.skippedOff = -1
	s.winInit = false
	s.blockStart = 0
	s.pending = s.pending[:0]
	s.streamInfos = s.streamInfos[:0]

	// Read sidecar stream header.
	if _, err := s.readFull(s.tmp[:4]); err != nil {
		return fmt.Errorf("minlz: sidecar header: %w", err)
	}
	if s.tmp[0] != ChunkTypeStreamIdentifier {
		return ErrSidecarInvalid
	}
	chunkLen := int(s.tmp[1]) | int(s.tmp[2])<<8 | int(s.tmp[3])<<16
	if chunkLen > maxStreamIDLen {
		return ErrUnsupported
	}
	if chunkLen < magicBodyLen {
		return ErrSidecarInvalid
	}
	var body [maxStreamIDLen]byte
	if _, err := s.readFull(body[:chunkLen]); err != nil {
		return err
	}
	id, err := parseMinLZStreamID(body[:chunkLen])
	if err != nil {
		return err
	}
	mb := id.maxBlock
	s.simd = id.simd
	s.sideMaxBlk = mb
	// Effective cap = min(configured ceiling, this stream's declared max).
	s.maxBlock = min(s.maxBlockCfg, mb)
	s.dict, s.wantDict = nil, id.dict

	// Pending decode batch — list of refs whose pending tables don't prove
	// absence, accumulated so the I/O can be coalesced.
	var batch []pendingDecode

	flushBatch := func() error {
		if len(batch) == 0 {
			return nil
		}
		err := s.decodeBatch(batch, pattern, fn)
		batch = batch[:0]
		return err
	}

	// A sidecar is auto-loaded and trusted to cover the main stream, so
	// one cut short (e.g. a failed build) must not end the search silently.
	streamOpen := true

	// Walk sidecar.
	for {
		ct, cl, err := s.readChunkHeader()
		if err != nil {
			if errors.Is(err, io.EOF) {
				if streamOpen {
					return fmt.Errorf("%w: missing EOF chunk", ErrSidecarInvalid)
				}
				return s.finalize(pattern, fn, flushBatch)
			}
			return err
		}
		// Search chunks need the stream they belong to; between streams only
		// a stream identifier or skippable chunks may follow.
		if !streamOpen && ct != ChunkTypeStreamIdentifier && (nonSkippable(ct) || ct >= chunkTypeSearchInfo && ct <= chunkTypeRemoteBlockRef) {
			return fmt.Errorf("%w: chunk 0x%02x after EOF chunk", ErrSidecarInvalid, ct)
		}
		// Only search info comes before the reference to the dictionary chunk (SPEC_DICT.md A.3).
		if s.wantDict && ct != chunkTypeSearchInfo && ct != chunkTypeRemoteBlockRef {
			return fmt.Errorf("%w: chunk 0x%02x before the reference to the dictionary chunk", ErrSidecarInvalid, ct)
		}
		switch ct {
		case chunkTypeSearchInfo:
			payload, err := s.readPayload(cl)
			if err != nil {
				return err
			}
			cfg, err := parseSearchInfo(payload)
			if err != nil {
				return err
			}
			// Pre-size the per-position table scratch to the config's max
			// bitmap (reductions=0 → 1<<(baseTableSize-3) bytes), so the
			// per-block copyPendingTable copies into existing storage.
			i := len(s.streamInfos)
			for i >= len(s.tableBufs) {
				s.tableBufs = append(s.tableBufs, nil)
			}
			if maxBmp := 1 << (cfg.baseTableSize - 3); cap(s.tableBufs[i]) < maxBmp {
				s.tableBufs[i] = make([]byte, 0, maxBmp)
			}
			s.streamInfos = append(s.streamInfos, cfg)
			if s.infoCB != nil {
				s.infoCB(cfg)
			}

		case chunkTypeSearchTable:
			payload, err := s.readPayload(cl)
			if err != nil {
				return err
			}
			cfg, reductions, table, err := parseSearchTable(payload, s.ignoreCRC)
			if err != nil {
				return err
			}
			tcopy := s.copyPendingTable(table)
			s.pending = append(s.pending, blockTableEntry{cfg: cfg, reductions: reductions, table: tcopy})
			if s.collectStats {
				if !s.winInit {
					s.winCfg = cfg
					s.searchWindows = s.stats.initWindows(&cfg, pattern)
					s.winInit = true
				} else if s.searchWindows != nil && !sameSearchLayout(&s.winCfg, &cfg) {
					s.searchWindows = nil // config drift: stop, mixed layouts would mislabel
				}
				s.stats.tallyWindows(s.searchWindows, cfg.baseTableSize, reductions, tcopy)
				s.statsAccumTable(cfg.baseTableSize, reductions, tcopy, cl, false)
			}

		case chunkTypeSearchTableCompressed:
			payload, err := s.readPayload(cl)
			if err != nil {
				return err
			}
			headCfg, headRed, err := parseSearchTableCompressedHeader(payload)
			if err != nil {
				return err
			}
			if !patternCanUseConfig(&headCfg, pattern) {
				// Bitmap is irrelevant for this pattern — skip the expensive
				// huff0/sparse decode. Recorded with table=nil so blockDecision
				// counts it correctly against TablesUnusable.
				s.pending = append(s.pending, blockTableEntry{cfg: headCfg, reductions: headRed, table: nil})
				if s.collectStats {
					s.stats.TablesPresent++
					s.stats.TablesBytes += int64(cl + 4)
					s.stats.TablesCompressed++
					s.stats.TablesCompressedBytes += int64(cl + 4)
					s.stats.TableBitmapBytes += int64(1 << (headCfg.baseTableSize - headRed - 3))
					s.stats.TableBitsSum += int(headCfg.baseTableSize - headRed)
					s.stats.TableReductionsSum += int(headRed)
				}
				continue
			}
			if s.cstDec == nil {
				s.cstDec = newCSTDecoder()
			}
			cfg, reductions, table, err := parseSearchTableCompressed(payload, s.cstDec, s.ignoreCRC)
			if err != nil {
				return err
			}
			tcopy := s.copyPendingTable(table)
			s.pending = append(s.pending, blockTableEntry{cfg: cfg, reductions: reductions, table: tcopy})
			if s.collectStats {
				if !s.winInit {
					s.winCfg = cfg
					s.searchWindows = s.stats.initWindows(&cfg, pattern)
					s.winInit = true
				} else if s.searchWindows != nil && !sameSearchLayout(&s.winCfg, &cfg) {
					s.searchWindows = nil // config drift: stop, mixed layouts would mislabel
				}
				s.stats.tallyWindows(s.searchWindows, cfg.baseTableSize, reductions, tcopy)
				s.statsAccumTable(cfg.baseTableSize, reductions, tcopy, cl, true)
				// Compressed sub-block stats live on the cstDecoder after parse.
				s.stats.CompressedBlocksTotal += s.cstDec.lastBlocks
				s.stats.CompressedBlocksRaw += s.cstDec.lastBlocksRaw
				s.stats.CompressedBlocksRLE += s.cstDec.lastBlocksRLE
				s.stats.CompressedBlocksSparse += s.cstDec.lastBlocksSparse
				s.stats.CompressedTablesSum += s.cstDec.lastTables
				s.stats.CompressedBytesTabled += int64(s.cstDec.lastBytesTabled)
				s.stats.CompressedBytesRaw += int64(s.cstDec.lastBytesRaw)
				s.stats.CompressedBytesRLE += int64(s.cstDec.lastBytesRLE)
				s.stats.CompressedBytesSparse += int64(s.cstDec.lastBytesSparse)
				s.stats.CompressedBytesTableHeaders += int64(s.cstDec.lastBytesTableHeader)
			}

		case chunkTypeRemoteBlockRef:
			payload, err := s.readPayload(cl)
			if err != nil {
				return err
			}
			refs, err := parseRemoteBlockRef(payload, s.sideMaxBlk, s.wantDict)
			if err != nil {
				return err
			}
			// Tables apply to the FIRST ref only (per spec — multi-block
			// 0x47 implies "no indexes between"). Subsequent refs in the
			// same chunk have no tables.
			tablesForFirst := s.pending
			s.pending = nil
			if s.wantDict {
				// The first is the dictionary chunk, which no table comes before.
				s.wantDict = false
				if s.dict, err = s.readDict(refs[0].offset); err != nil {
					return err
				}
				refs = refs[1:]
			}
			for i := range refs {
				refs[i].dict = s.dict
			}
			// Resolve any deferred block using the NEW tables (this 0x47
			// belongs to the next block, whose tables are tablesForFirst).
			// If all absent hashes from the deferred block are present in
			// the new table, decode the deferred; otherwise skip it.
			if s.sideDeferred != nil {
				next := tablesForFirst
				if len(refs) == 0 || refs[0].uncompSize < len(pattern)-1 {
					// A match can reach past a shorter next block, whose table then misses its later windows.
					next = nil
				}
				if err := s.resolveSideDeferred(next, &batch, flushBatch, fn); err != nil {
					return err
				}
			}
			for i, ref := range refs {
				var tables []blockTableEntry
				if i == 0 {
					tables = tablesForFirst
				}
				if s.collectStats {
					s.stats.BlocksTotal++
				}
				s.countSkipped(ref.offset)
				s.tailRescue = false
				lead := s.lead
				s.lead = 0
				// A match from the skipped block before can pass a block shorter than the
				// pattern, whose table then lacks it: decode the skipped block first, so
				// the boundary checks below see its tail.
				if lead > 0 && ref.uncompSize < len(pattern)-1 {
					if err := s.lookBack(nil, pattern, lead, ref.offset); err != nil {
						return err
					}
					lead = 0
				}
				skip, anyUsable, by := s.blockDecision(tables, pattern)
				if s.bail && !anyUsable {
					return ErrSearchTablesUnusable
				}
				if skip {
					// Decode the coalesced batch now so tailBuf reflects the run
					// of blocks immediately preceding this one. The boundary guard
					// needs that real tail; batched decoding would otherwise leave
					// it stale from an earlier flush, and if that stale tail
					// happened to be a pattern prefix every skip would be vetoed.
					if err := flushBatch(); err != nil {
						return err
					}
					// When the table proving the skip can't rule out a match from the skipped block
					// before, decode that block, so the boundary check below sees its tail.
					if lead > 0 && !leadCovered(&by.cfg, by.table, pattern, lead, ref.uncompSize) {
						if err := s.lookBack(nil, pattern, lead, ref.offset); err != nil {
							return err
						}
						lead = 0
					}
				}
				if skip && (len(s.tailBuf) == 0 || !canBoundaryMatch(s.tailBuf, pattern)) {
					if s.collectStats {
						s.stats.BlocksSkipped++
					}
					s.skippedOff = ref.offset
					// The skipped block's compressed data stays in main for
					// lazy retrieval via SearchResult.PrevBlock().
					s.prevLazy = &lazyMainBlock{
						main:       s.main,
						offset:     ref.offset,
						uncompSize: ref.uncompSize,
						ignoreCRC:  s.ignoreCRC,
						maxBlock:   s.maxBlock,
						simd:       s.simd,
						dict:       ref.dict,
					}
					s.prevBlock = nil
					s.tailBuf = s.tailBuf[:0]
					// An all-zero table can't prove absence in a no-overlap final
					// block; remember it so end-of-stream scans this block.
					s.tailRescue = tableAllZero(by.table)
					s.tailRescueRef = ref
					s.tailRescueOff = s.blockStart
					if len(s.deferred) > 0 {
						if err := s.flushDeferred(nil, fn); err != nil {
							return err
						}
					}
					s.blockStart += int64(ref.uncompSize)
					s.lead = patternLead(&by.cfg, pattern)
					continue
				}
				// Deferred-decode optimisation (SPEC §B.4): when the table
				// says "might match" but the only way that could be true is
				// via a straddling match into the next block, postpone the
				// decision until the next block's table arrives. Restricted
				// to single-config tables and no boundary risk from prev.
				if !skip && i == 0 && len(tables) == 1 && len(s.streamInfos) == 1 && tables[0].table != nil && s.sideDeferred == nil {
					t := &tables[0]
					if hashes := patternDeferHashes(&t.cfg, t.table, t.reductions, pattern); hashes != nil {
						// Flush first so tailBuf reflects the immediately-preceding
						// block before the boundary guard (same staleness reason as
						// the skip path above).
						if err := flushBatch(); err != nil {
							return err
						}
						// The single stream info doesn't make the tables of the blocks the same config.
						if lead > 0 && !leadCovered(&t.cfg, t.table, pattern, lead, ref.uncompSize) {
							if err := s.lookBack(nil, pattern, lead, ref.offset); err != nil {
								return err
							}
							lead = 0
						}
						if len(s.tailBuf) == 0 || !canBoundaryMatch(s.tailBuf, pattern) {
							refCopy := ref
							s.sideDeferred = &refCopy
							s.sideDeferredHashes = hashes
							s.sideDeferredCfg = t.cfg
							s.sideDeferredLead = patternLead(&t.cfg, pattern)
							if s.collectStats {
								s.stats.BlocksDeferred++
							}
							s.prevBlock = nil
							s.tailBuf = s.tailBuf[:0]
							s.prevLazy = &lazyMainBlock{
								main:       s.main,
								offset:     ref.offset,
								uncompSize: ref.uncompSize,
								ignoreCRC:  s.ignoreCRC,
								maxBlock:   s.maxBlock,
								simd:       s.simd,
								dict:       ref.dict,
								deferred:   true,
							}
							// Do NOT advance blockStart here — the deferred
							// resolution path advances it: processBlock advances
							// on decode; resolveSideDeferred advances on skip.
							continue
						}
						// Boundary risk from the real previous block — fall
						// through and decode this block now.
					}
				}
				// Must decode. tableNoMatch is true when the table proved
				// absence but we still decode for a boundary check — used
				// post-decode to prevent the cascade into the next block.
				// Bound the coalesced read: when no block can be skipped the
				// run would otherwise span, and buffer, the whole main stream.
				if len(batch) > 0 && ref.offset-batch[0].ref.offset >= maxSidecarBatchSpan {
					if err := flushBatch(); err != nil {
						return err
					}
				}
				batch = append(batch, pendingDecode{ref: ref, tables: tables, tableNoMatch: skip, lead: lead})
			}

		case chunkTypeEOF:
			if cl > binary.MaxVarintLen64 {
				return ErrSidecarInvalid
			}
			if cl > 0 {
				if _, err := s.readFull(s.tmp[:cl]); err != nil {
					return err
				}
			}
			// End of one sidecar stream. Conservatively resolve any deferred
			// (no next table available → decode), drain any pending decode
			// batch and deferred match. Continue the outer loop — a
			// concatenated stream may follow. If io.EOF is returned by the
			// next chunk read, we finalize cleanly.
			if s.sideDeferred != nil {
				batch = append(batch, pendingDecode{
					ref:          *s.sideDeferred,
					tableNoMatch: false,
				})
				s.sideDeferred = nil
				s.sideDeferredHashes = nil
			}
			if err := flushBatch(); err != nil {
				return err
			}
			// Scan a tail block held back from skipping (final block of this stream).
			if err := s.rescueTail(pattern, fn); err != nil {
				return err
			}
			s.countLastSkipped()
			if len(s.deferred) > 0 {
				if err := s.flushDeferred(nil, fn); err != nil {
					return err
				}
			}
			// Per-stream block-context state (prev/pending) is cleared here;
			// blockStart is preserved so SearchStats.UncompressedSize reflects
			// the total when the loop exits without another stream identifier.
			// It is reset on the next ChunkTypeStreamIdentifier (mirrors
			// BlockSearcher's behaviour).
			s.pending = nil
			s.prevBlock = nil
			s.prevLazy = nil
			s.lead = 0
			s.tailBuf = s.tailBuf[:0]
			s.streamInfos = s.streamInfos[:0]
			streamOpen = false

		case ChunkTypeStreamIdentifier:
			if streamOpen {
				return fmt.Errorf("%w: missing EOF chunk", ErrSidecarInvalid)
			}
			streamOpen = true
			// Concatenated sidecar stream starts here. Conservatively resolve
			// any deferred from the prior stream first.
			if s.sideDeferred != nil {
				batch = append(batch, pendingDecode{
					ref:          *s.sideDeferred,
					tableNoMatch: false,
				})
				s.sideDeferred = nil
				s.sideDeferredHashes = nil
				if err := flushBatch(); err != nil {
					return err
				}
			}
			// Scan a tail block held back from the prior stream (defensive: a
			// well-formed stream ends with chunkTypeEOF, which already rescues).
			if err := s.rescueTail(pattern, fn); err != nil {
				return err
			}
			s.countLastSkipped()
			if cl > maxStreamIDLen {
				return ErrUnsupported
			}
			if cl < magicBodyLen {
				return ErrSidecarInvalid
			}
			var body [maxStreamIDLen]byte
			if _, err := s.readFull(body[:cl]); err != nil {
				return err
			}
			id, err := parseMinLZStreamID(body[:cl])
			if err != nil {
				return err
			}
			mb := id.maxBlock
			s.simd = id.simd
			s.sideMaxBlk = mb
			s.maxBlock = min(s.maxBlockCfg, mb)
			s.dict, s.wantDict = nil, id.dict
			// New stream — offsets/context don't cross stream boundaries.
			s.blockStart = 0
			s.prevBlock = nil
			s.prevLazy = nil
			s.lead = 0
			s.tailBuf = s.tailBuf[:0]

		default:
			if nonSkippable(ct) {
				return ErrUnsupported
			}
			// Skip unknown skippable chunk.
			if err := s.discard(cl); err != nil {
				return err
			}
		}
	}
}

// finalize drains pending state at end-of-sidecar.
func (s *SidecarSearcher) finalize(pattern []byte, fn func(SearchResult) error, flush func() error) error {
	if s.collectStats {
		defer func() { s.stats.UncompressedSize = s.blockStart }()
	}
	if err := flush(); err != nil {
		return err
	}
	if err := s.rescueTail(pattern, fn); err != nil {
		return err
	}
	s.countLastSkipped()
	if len(s.deferred) > 0 {
		if err := s.flushDeferred(nil, fn); err != nil {
			return err
		}
	}
	return nil
}

// countSkipped counts the pending skipped block in CompBytesSkipped, given
// the offset of the block after it: the distance less the chunk header,
// which matches BlockSearcher unless other chunks lie in between (they are
// not read either).
func (s *SidecarSearcher) countSkipped(next int64) {
	if s.collectStats && s.skippedOff >= 0 && next > s.skippedOff {
		s.stats.CompBytesSkipped += next - s.skippedOff - 4
	}
	s.skippedOff = -1
}

// countLastSkipped counts a skipped final block of a stream, which has no
// next block, by reading its chunk header.
func (s *SidecarSearcher) countLastSkipped() {
	if s.collectStats && s.skippedOff >= 0 {
		var hdr [4]byte
		if _, err := s.main.ReadAt(hdr[:], s.skippedOff); err == nil {
			s.stats.CompBytesSkipped += int64(hdr[1]) | int64(hdr[2])<<8 | int64(hdr[3])<<16
		}
	}
	s.skippedOff = -1
}

// rescueTail fetches and scans a block that was skipped only because its
// (prefix) table was all-zero, once that block proves to be a stream's final
// block (its table has no forward overlap, so an all-zero table cannot prove a
// prefix-only pattern absent). No-op unless tailRescue is set; clears the flag.
func (s *SidecarSearcher) rescueTail(pattern []byte, fn func(SearchResult) error) error {
	if !s.tailRescue {
		return nil
	}
	s.tailRescue = false
	s.skippedOff = -1 // the block is searched after all
	blk, err := readAndDecodeMainBlock(s.main, s.tailRescueRef.offset, s.tailRescueRef.uncompSize, s.maxBlock, s.simd, s.ignoreCRC, s.tailRescueRef.dict)
	if err != nil {
		return err
	}
	if s.collectStats {
		// Re-classify the block: searched, not skipped.
		s.stats.BlocksSkipped--
		s.stats.BlocksSearched++
		s.stats.UncompBytesSearched += int64(len(blk))
	}
	s.blockMatches = 0
	// An all-zero table is skipped only when no boundary match from the previous
	// block is possible, so the block is self-contained and needs no prev context.
	s.prevBlock = nil
	s.prevLazy = nil
	s.tailBuf = s.tailBuf[:0]
	if err := s.dispatchSidecarMatches(blk, nil, 0, s.tailRescueOff, pattern, fn); err != nil {
		return err
	}
	if s.collectStats && s.blockMatches == 0 {
		s.stats.BlocksFalsePositive++
	}
	return nil
}

// resolveSideDeferred resolves the pending deferred block using the new
// block's tables. When all absent hashes from the deferred block are also
// present in nextTables, a boundary-straddling match remains possible —
// the deferred block is decoded (added to batch and flushed so prevBlock
// is updated). When any hash is missing, the boundary match is impossible
// and the deferred block is skipped without decoding.
//
// If nextTables is empty the resolution falls back to "decode" (conservative).
func (s *SidecarSearcher) resolveSideDeferred(nextTables []blockTableEntry, batch *[]pendingDecode, flushBatch func() error, fn func(SearchResult) error) error {
	if s.sideDeferred == nil {
		return nil
	}
	defer func() {
		s.sideDeferred = nil
		s.sideDeferredHashes = nil
	}()

	// Decide. Without a usable next-block table, decode conservatively.
	// A table of another layout doesn't answer the hashes.
	skip := false
	if len(nextTables) > 0 && nextTables[0].table != nil && sameSearchLayout(&s.sideDeferredCfg, &nextTables[0].cfg) {
		t := &nextTables[0]
		// Per SPEC §B.4: ALL absent hashes must be present in the next
		// block's table for the boundary match to remain possible.
		if !checkDeferredHashes(t.table, t.reductions, t.cfg.baseTableSize, s.sideDeferredHashes) {
			skip = true
		}
	}
	if skip {
		if err := flushBatch(); err != nil {
			return err
		}
		if s.collectStats {
			s.stats.BlocksSkipped++
			s.stats.BlocksDeferredSkipped++
		}
		s.skippedOff = s.sideDeferred.offset
		// No forward context: the next block is skipped.
		if len(s.deferred) > 0 {
			if err := s.flushDeferred(nil, fn); err != nil {
				return err
			}
		}
		// The deferred block stays available lazily via main; prev was
		// already set to its lazyMainBlock at defer time, leave it as-is.
		s.prevBlock = nil
		// Advance past the skipped deferred block.
		s.blockStart += int64(s.sideDeferred.uncompSize)
		// The next table rules out only matches whose first window is in the block.
		s.lead = s.sideDeferredLead
		return nil
	}
	// Decode the deferred block — flush so prevBlock is updated to its
	// decoded data before the next ref is processed.
	*batch = append(*batch, pendingDecode{
		ref:          *s.sideDeferred,
		tableNoMatch: false,
	})
	return flushBatch()
}

// blockDecision applies the multi-table policy:
//   - If any usable table proves the pattern absent, the block can be skipped.
//   - If at least one table is usable and none prove absence, the block must
//     be decoded.
//   - If no tables are usable (or none are present at all), the caller falls
//     back to decode (or bails).
//
// by is the table that proves absence.
func (s *SidecarSearcher) blockDecision(tables []blockTableEntry, pattern []byte) (skip, anyUsable bool, by *blockTableEntry) {
	if len(tables) == 0 {
		if s.collectStats {
			s.stats.TablesMissing++
		}
		return false, false, nil
	}
	for i := range tables {
		t := &tables[i]
		if t.table == nil {
			// Bitmap decode was skipped because the config alone proved the
			// pattern was unanswerable — same as canUse=false.
			continue
		}
		canUse, mightMatch := patternCanMatch(&t.cfg, t.table, t.reductions, pattern)
		if !canUse {
			continue
		}
		anyUsable = true
		if !mightMatch {
			return true, true, t
		}
	}
	if !anyUsable {
		if s.collectStats {
			s.stats.TablesUnusable++
		}
	}
	return false, anyUsable, nil
}

// decodeBatch issues one (or, in pathological cases, more) ReadAt(s) to fetch
// the compressed chunks for the batched refs, then decodes and searches each.
func (s *SidecarSearcher) decodeBatch(batch []pendingDecode, pattern []byte, fn func(SearchResult) error) error {
	if len(batch) == 0 {
		return nil
	}
	first := batch[0].ref
	last := batch[len(batch)-1].ref
	// Conservative upper bound for the last block's chunk size: header (4) +
	// checksum (4) + uvarint length (<=5) + max-encoded data.
	lastMaxLen := MaxEncodedLen(last.uncompSize) + obufHeaderLen + binary.MaxVarintLen64
	rangeEnd := last.offset + int64(lastMaxLen)
	rangeStart := first.offset
	rangeLen := rangeEnd - rangeStart
	if rangeLen <= 0 || rangeLen > math.MaxInt {
		return errors.New("minlz: sidecar: invalid batch range")
	}
	rangeLenI := int(rangeLen)
	// Make the buffer.
	if cap(s.scratch) < rangeLenI {
		s.scratch = make([]byte, rangeLenI)
	}
	buf := s.scratch[:rangeLenI]

	// Read the range in concurrent pieces split at block starts, so blocks
	// are decoded while later pieces are still being read.
	pieceLen := int64(max(rangeLenI/s.concurrency, minSidecarReadPiece))
	pieces := make([]*readPiece, 0, rangeLenI/minSidecarReadPiece+1)
	inPiece := make([]*readPiece, len(batch))
	for i, pd := range batch {
		if np := len(pieces); np == 0 || pd.ref.offset-pieces[np-1].off >= pieceLen && pd.ref.offset < rangeEnd {
			pieces = append(pieces, &readPiece{off: pd.ref.offset, done: make(chan struct{})})
		}
		inPiece[i] = pieces[len(pieces)-1]
	}
	for i, p := range pieces {
		end := rangeEnd
		if i+1 < len(pieces) {
			end = pieces[i+1].off
		}
		go p.read(s.main, buf[p.off-rangeStart:end-rangeStart])
	}

	// Blocks are decoded and scanned concurrently, up to s.concurrency ahead
	// of the block being dispatched; dispatch stays in stream order.
	scans := make([]chan blockScan, len(batch))
	defer func() {
		// After an early return, wait for reads and scans still using buf,
		// which is reused.
		for _, c := range scans {
			if c != nil {
				<-c
			}
		}
		for _, p := range pieces {
			<-p.done
		}
	}()
	next := 0
	for i, pd := range batch {
		for ; next < len(batch) && next < i+s.concurrency; next++ {
			c := make(chan blockScan, 1)
			scans[next] = c
			go func(p *readPiece, ref remoteRef) {
				<-p.done
				if p.err != nil {
					c <- blockScan{err: p.err}
					return
				}
				c <- s.scanBlock(p.buf, p.off, ref, pattern)
			}(inPiece[next], batch[next].ref)
		}
		r := <-scans[i]
		scans[i] = nil
		if r.err != nil {
			return r.err
		}
		if err := s.processBlock(r, pd, pattern, fn); err != nil {
			return err
		}
	}
	return nil
}

// readPiece is part of a batch's main-stream range, read concurrently.
type readPiece struct {
	off  int64
	buf  []byte // bytes read; valid once done is closed
	err  error
	done chan struct{}
}

func (p *readPiece) read(r io.ReaderAt, b []byte) {
	n, err := r.ReadAt(b, p.off)
	if err != nil && !errors.Is(err, io.EOF) {
		p.err = err
	}
	p.buf = b[:n]
	close(p.done)
}

// blockScan is a decoded main-stream block and the offsets of every pattern
// occurrence in it.
type blockScan struct {
	decoded []byte
	buf     decBuf // the buffer of decoded
	matches []int
	rest    int // offset from which dispatch scans for more matches, or -1
	err     error
}

// scanBlock locates the data chunk of ref in buf, which holds the main stream
// from bufOff, then decodes it and finds every occurrence of pattern.
// It only reads s, so blocks can be scanned concurrently.
func (s *SidecarSearcher) scanBlock(buf []byte, bufOff int64, ref remoteRef, pattern []byte) blockScan {
	off := int(ref.offset - bufOff)
	if off < 0 || off+4 > len(buf) {
		return blockScan{err: fmt.Errorf("%w: ReadAt did not return enough bytes for block at offset %d", ErrSidecarInvalid, ref.offset)}
	}
	hdr := buf[off : off+4]
	ct := hdr[0]
	cl := int(hdr[1]) | int(hdr[2])<<8 | int(hdr[3])<<16
	var payload []byte
	if end := off + 4 + cl; end <= len(buf) {
		payload = buf[off+4 : end]
	} else {
		// Fall back to a per-block ReadAt for this oversize block.
		full := make([]byte, 4+cl)
		n, e := s.main.ReadAt(full, ref.offset)
		if e != nil && !errors.Is(e, io.EOF) {
			return blockScan{err: e}
		}
		if n != len(full) {
			return blockScan{err: io.ErrUnexpectedEOF}
		}
		payload = full[4:]
	}
	if !isDataChunk(ct) {
		return blockScan{err: fmt.Errorf("%w: expected data chunk at offset %d, got 0x%02x", ErrSidecarInvalid, ref.offset, ct)}
	}
	if cl < checksumSize {
		return blockScan{err: ErrCorrupt}
	}
	var db decBuf
	select {
	case db = <-s.bufs:
	default:
	}
	decoded, err := decodeDataChunk(&db, ct, payload, ref.uncompSize, s.maxBlock, s.simd, s.ignoreCRC, ref.dict)
	if err != nil {
		return blockScan{err: err}
	}
	matches, rest := indexMatches(decoded, pattern, maxScanMatches)
	return blockScan{decoded: decoded, buf: db, matches: matches, rest: rest}
}

// indexMatches returns the offsets of up to limit occurrences of pattern in
// b, including overlapping ones, and the offset to scan on from, or -1 when
// all were found.
func indexMatches(b, pattern []byte, limit int) ([]int, int) {
	var idx []int
	for off := 0; ; {
		if len(idx) == limit {
			return idx, off
		}
		i := bytes.Index(b[off:], pattern)
		if i < 0 {
			return idx, -1
		}
		idx = append(idx, off+i)
		off += i + 1
	}
}

// processBlock runs the search dispatch for a scanned block.
func (s *SidecarSearcher) processBlock(r blockScan, pd pendingDecode, pattern []byte, fn func(SearchResult) error) error {
	decoded := r.decoded
	if s.collectStats {
		s.stats.BlocksSearched++
		s.stats.UncompBytesSearched += int64(len(decoded))
	}
	s.blockMatches = 0
	if pd.lead > 0 {
		if err := s.lookBack(decoded, pattern, pd.lead, pd.ref.offset); err != nil {
			return err
		}
	}
	blockOff := s.blockStart
	s.blockStart += int64(len(decoded))
	if len(s.deferred) > 0 {
		if err := s.flushDeferred(decoded, fn); err != nil {
			return err
		}
	}
	if err := s.dispatchSidecarMatches(decoded, r.matches, r.rest, blockOff, pattern, fn); err != nil {
		return err
	}
	if s.collectStats && s.blockMatches == 0 {
		s.stats.BlocksFalsePositive++
	}
	old, oldBuf := s.prevBlock, s.prevBuf
	if pd.tableNoMatch {
		// Block was decoded only because the prev block forced a boundary
		// check. The table already proved no match inside this block — do
		// not keep it as prevBlock or the cascade continues unboundedly.
		if s.collectStats {
			s.stats.BlocksBoundaryScanned++
		}
		s.prevBlock = nil
	} else {
		s.prevBlock, s.prevBuf = decoded, r.buf
	}
	s.prevLazy = nil
	s.recycle(old, oldBuf)
	if s.prevBlock == nil {
		s.recycle(decoded, r.buf)
	}
	return nil
}

// lookBack decodes the skipped block held in prevLazy for the boundary scan of
// blk, the block of the reference at nextOff, when blk continues the pattern from
// one of the last lead bytes of the skipped block: a match can start there without
// a window in its table (see lead). With blk nil it decodes the skipped block
// regardless. The block of blk starts at s.blockStart.
func (s *SidecarSearcher) lookBack(blk, pattern []byte, lead int, nextOff int64) error {
	lb := s.prevLazy
	if lb == nil || blk != nil && !leadContinues(blk, pattern, min(lead, lb.uncompSize)) {
		return nil
	}
	prev, err := readAndDecodeMainBlock(lb.main, lb.offset, lb.uncompSize, lb.maxBlock, lb.simd, lb.ignoreCRC, lb.dict)
	if err != nil {
		return err
	}
	if s.collectStats {
		// Re-classify the block: decoded for the boundary scan, not skipped. countSkipped counted it already.
		s.stats.BlocksSkipped--
		if lb.deferred {
			s.stats.BlocksDeferredSkipped--
		}
		s.stats.CompBytesSkipped -= nextOff - lb.offset - 4
		s.stats.BlocksSearched++
		s.stats.BlocksBoundaryScanned++
		s.stats.UncompBytesSearched += int64(len(prev))
	}
	// prev is not from s.bufs, and prevBuf may hold a buffer recycled already.
	s.prevBlock, s.prevBuf = prev, decBuf{}
	s.prevLazy = nil
	s.updateTail(prev, s.blockStart, len(pattern)-1)
	return nil
}

// recycle offers the buffer db of a decoded block b for reuse unless a deferred
// match still holds b. SearchResult.Blocks are only valid during the callback.
func (s *SidecarSearcher) recycle(b []byte, db decBuf) {
	if len(b) == 0 {
		return
	}
	for _, d := range s.deferred {
		if len(d.blk) > 0 && &d.blk[0] == &b[0] {
			return
		}
	}
	select {
	case s.bufs <- db:
	default:
	}
}

// updateTail records blk (ending at stream offset endOff) as the most recent
// contiguous decoded data, retaining its last keep bytes for the next block's
// boundary scan. Mirrors BlockSearcher.updateTail; short blocks accumulate so
// the tail spans keep bytes whenever that much contiguous data exists.
func (s *SidecarSearcher) updateTail(blk []byte, endOff int64, keep int) {
	if keep <= 0 {
		s.tailBuf = s.tailBuf[:0]
		return
	}
	if len(blk) >= keep {
		s.tailBuf = append(s.tailBuf[:0], blk[len(blk)-keep:]...)
	} else {
		if drop := len(s.tailBuf) + len(blk) - keep; drop > 0 {
			s.tailBuf = append(s.tailBuf[:0], s.tailBuf[min(drop, len(s.tailBuf)):]...)
		}
		s.tailBuf = append(s.tailBuf, blk...)
	}
	s.tailOff = endOff - int64(len(s.tailBuf))
}

// dispatchSidecarMatches mirrors BlockSearcher.dispatchMatches but uses
// lazyMainBlock for prev-block lazy access. matches are the first occurrences
// of pattern in blk; if rest >= 0 it scans for more from there (see
// indexMatches).
func (s *SidecarSearcher) dispatchSidecarMatches(blk []byte, matches []int, rest int, blockOff int64, pattern []byte, fn func(SearchResult) error) error {
	var fc fwdCtx
	prevBlockStart := blockOff
	if s.prevBlock != nil {
		prevBlockStart = blockOff - int64(len(s.prevBlock))
	} else if s.prevLazy != nil {
		prevBlockStart = blockOff - int64(s.prevLazy.uncompSize)
	}
	// Boundary scan over the rolling tail of the contiguous decoded run, so a
	// match straddling 3+ blocks (e.g. across a short Flush block shorter than
	// len(pattern)-1) is found even when prevBlock alone is too short.
	if len(s.tailBuf) > 0 && len(pattern) > 1 {
		tail := s.tailBuf
		head := blk[:min(len(blk), len(pattern)-1)]
		s.bbuf = append(append(s.bbuf[:0], tail...), head...)
		bOff := 0
		for {
			idx := bytes.Index(s.bbuf[bOff:], pattern)
			if idx < 0 {
				break
			}
			absIdx := bOff + idx
			matchInTail := len(tail) - absIdx
			if matchInTail <= 0 || matchInTail >= len(pattern) {
				bOff = absIdx + 1
				continue
			}
			streamOff := s.tailOff + int64(absIdx)
			// Prefer the full previous block for context; fall back to the tail
			// when the match starts before prevBlock (a 3+ block straddle).
			var result SearchResult
			if s.prevBlock != nil && streamOff >= prevBlockStart {
				result = SearchResult{
					Blocks:       [2][]byte{s.prevBlock, blk},
					Offset:       int(streamOff - prevBlockStart),
					StreamOffset: streamOff,
					BlockStart:   prevBlockStart,
					PrevBlockLen: len(s.prevBlock),
				}
			} else {
				result = SearchResult{
					Blocks:       [2][]byte{tail, blk},
					Offset:       absIdx,
					StreamOffset: streamOff,
					BlockStart:   s.tailOff,
					PrevBlockLen: len(tail),
				}
			}
			s.blockMatches++
			if err := fn(result); err != nil {
				if !errors.Is(err, ErrSearchForward) {
					return err
				}
				s.deferred = append(s.deferred, forwardMatch(result, &fc))
			}
			bOff = absIdx + 1
		}
	}

	for mi := 0; ; mi++ {
		var matchOff int
		if mi < len(matches) {
			matchOff = matches[mi]
		} else {
			if rest < 0 {
				break
			}
			i := bytes.Index(blk[rest:], pattern)
			if i < 0 {
				break
			}
			matchOff = rest + i
			rest = matchOff + 1
		}
		streamOff := blockOff + int64(matchOff)

		var result SearchResult
		if s.prevBlock != nil {
			result = SearchResult{
				Blocks:       [2][]byte{s.prevBlock, blk},
				Offset:       len(s.prevBlock) + matchOff,
				StreamOffset: streamOff,
				BlockStart:   prevBlockStart,
				PrevBlockLen: len(s.prevBlock),
			}
		} else if s.prevLazy != nil {
			// Build a SearchResult whose PrevBlock() decodes lazily.
			lb := s.prevLazy
			result = SearchResult{
				Blocks:       [2][]byte{nil, blk},
				StreamOffset: streamOff,
				BlockStart:   prevBlockStart,
				PrevBlockLen: lb.uncompSize,
				Offset:       lb.uncompSize + matchOff,
				prevLazy:     wrapLazyMainBlock(lb),
			}
		} else {
			result = SearchResult{
				Blocks:       [2][]byte{nil, blk},
				StreamOffset: streamOff,
				BlockStart:   prevBlockStart,
				Offset:       matchOff,
			}
		}
		s.blockMatches++
		if err := fn(result); err != nil {
			if !errors.Is(err, ErrSearchForward) {
				return err
			}
			s.deferred = append(s.deferred, forwardMatch(result, &fc))
		}
	}
	s.updateTail(blk, blockOff+int64(len(blk)), len(pattern)-1)
	return nil
}

// flushDeferred re-dispatches the deferred ErrSearchForward matches with
// nextBlk as forward context.
func (s *SidecarSearcher) flushDeferred(nextBlk []byte, fn func(SearchResult) error) error {
	var err error
	s.deferred, err = flushForward(s.deferred, nextBlk, fn)
	return err
}

// statsAccumTable records per-table stats consistent with BlockSearcher.
func (s *SidecarSearcher) statsAccumTable(baseSize, reductions uint8, table []byte, chunkLen int, compressed bool) {
	s.stats.TablesPresent++
	s.stats.TablesBytes += int64(chunkLen + 4)
	if compressed {
		s.stats.TablesCompressed++
		s.stats.TablesCompressedBytes += int64(chunkLen + 4)
		s.stats.TableBitmapBytes += int64(len(table))
	}
	s.stats.TableBitsSum += int(baseSize - reductions)
	s.stats.TableReductionsSum += int(reductions)
	setBits := 0
	for _, b := range table {
		setBits += bits.OnesCount8(b)
	}
	pop := float64(setBits) * 100 / float64(len(table)*8)
	s.stats.TablePopSum += pop
	if s.stats.TablesPresent == 1 || pop < s.stats.TablePopMin {
		s.stats.TablePopMin = pop
	}
	if pop > s.stats.TablePopMax {
		s.stats.TablePopMax = pop
	}
}

// --- internal helpers --------------------------------------------------------

func (s *SidecarSearcher) readFull(buf []byte) (int, error) {
	n, err := io.ReadFull(s.sidecar, buf)
	if errors.Is(err, io.ErrUnexpectedEOF) {
		err = io.EOF
	}
	return n, err
}

func (s *SidecarSearcher) readChunkHeader() (chunkType byte, chunkLen int, err error) {
	if _, err = io.ReadFull(s.sidecar, s.tmp[:4]); err != nil {
		return 0, 0, err
	}
	return s.tmp[0], int(s.tmp[1]) | int(s.tmp[2])<<8 | int(s.tmp[3])<<16, nil
}

func (s *SidecarSearcher) readPayload(n int) ([]byte, error) {
	if cap(s.scratch) < n {
		s.scratch = make([]byte, n)
	}
	buf := s.scratch[:n]
	if _, err := io.ReadFull(s.sidecar, buf); err != nil {
		return nil, err
	}
	return buf, nil
}

func (s *SidecarSearcher) discard(n int) error {
	if n == 0 {
		return nil
	}
	_, err := io.CopyN(io.Discard, s.sidecar, int64(n))
	return err
}

// readDict reads the dictionary chunk at offset off in the main stream, and returns its dictionary (SPEC_DICT.md 3.5).
func (s *SidecarSearcher) readDict(off int64) (*Dict, error) {
	var hdr [4]byte
	if n, err := s.main.ReadAt(hdr[:], off); n < len(hdr) {
		if err == nil || errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return nil, err
	}
	if hdr[0] != chunkTypeDict && hdr[0] != chunkTypeDictID {
		return nil, fmt.Errorf("%w: expected a dictionary chunk at offset %d, got 0x%02x", ErrSidecarInvalid, off, hdr[0])
	}
	n := int(hdr[1]) | int(hdr[2])<<8 | int(hdr[3])<<16
	return s.dicts.read(io.NewSectionReader(s.main, off+4, int64(n)), hdr[0], n)
}

// readAndDecodeMainBlock fetches and decodes a block from the main stream
// via a single ReadAt. Returns the decoded bytes (newly allocated).
// d is the dictionary of the stream of the block, or nil.
func readAndDecodeMainBlock(main io.ReaderAt, offset int64, uncomp, maxBlock int, simd, ignoreCRC bool, d *Dict) ([]byte, error) {
	maxLen := MaxEncodedLen(uncomp) + obufHeaderLen + binary.MaxVarintLen64
	buf := make([]byte, maxLen)
	n, err := main.ReadAt(buf, offset)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	buf = buf[:n]
	if len(buf) < 4 {
		return nil, ErrCorrupt
	}
	ct := buf[0]
	cl := int(buf[1]) | int(buf[2])<<8 | int(buf[3])<<16
	if 4+cl > len(buf) {
		// Read more.
		extra := make([]byte, 4+cl)
		n, err := main.ReadAt(extra, offset)
		if err != nil && !errors.Is(err, io.EOF) {
			return nil, err
		}
		if n != len(extra) {
			return nil, io.ErrUnexpectedEOF
		}
		buf = extra
	}
	return decodeDataChunk(&decBuf{}, ct, buf[4:4+cl], uncomp, maxBlock, simd, ignoreCRC, d)
}

// chunkBlock returns the decoded size, the block type and the block of the payload of a data chunk of type ct,
// whose checksum or hash it skips: for chunk 0x01, type 0 and the stored data.
// simd allows SIMD chunks. It checks the sizes, not the dictionary of the block (blockDictOf).
func chunkBlock(ct byte, payload []byte, maxBlock int, simd bool) (n, typ int, block []byte, err error) {
	if len(payload) < checksumSize {
		return 0, 0, nil, ErrCorrupt
	}
	switch ct {
	case chunkTypeUncompressedData:
		n, block = len(payload)-checksumSize, payload[checksumSize:]
	case chunkTypeMinLZCompressedData, chunkTypeMinLZCompressedDataCompCRC:
		var h int
		if n, h, typ, err = minLZChunkHeader(payload[checksumSize:]); err != nil {
			return 0, 0, nil, err
		}
		block = payload[checksumSize+h:]
	case chunkTypeMinLZSIMD:
		if !simd {
			return 0, 0, nil, ErrCorrupt
		}
		return simdChunkBlock(payload, maxBlock)
	default:
		return 0, 0, nil, ErrUnsupported
	}
	switch {
	case n > maxBlock:
		err = ErrTooLarge
	case ct != chunkTypeUncompressedData && (n == 0 || n < len(block)):
		err = ErrCorrupt
	}
	return n, typ, block, err
}

// decodeDataChunk decodes the payload of a data chunk to b, and returns the output.
// d is the dictionary of the stream, or nil: blocks of types 2-5 use it, and b keeps its content in front of the output.
// simd allows SIMD chunks. If uncompHint is not 0, the output must have that size.
func decodeDataChunk(b *decBuf, chunkType byte, payload []byte, uncompHint, maxBlock int, simd, ignoreCRC bool, d *Dict) ([]byte, error) {
	n, typ, block, err := chunkBlock(chunkType, payload, maxBlock, simd)
	if err != nil {
		return nil, err
	}
	bd, err := blockDictOf(d, typ, n, maxBlock)
	if err != nil {
		return nil, err
	}
	if uncompHint != 0 && n != uncompHint {
		return nil, fmt.Errorf("%w: decompressed size %d != hint %d", ErrSidecarInvalid, n, uncompHint)
	}
	sd := bd
	if b.d != nil && b.d == d && len(d.content)+n <= cap(b.b) {
		// Blocks without the dictionary keep its content where b holds it, for the blocks with it after them.
		sd = d
	}
	dst, cl := b.room(n, sd, maxBlock, 0)
	out := dst[cl:]
	checksum := binary.LittleEndian.Uint32(payload)
	switch chunkType {
	case chunkTypeUncompressedData:
		copy(out, block)
		if !ignoreCRC && crc(out) != checksum {
			return nil, ErrCRC
		}
	case chunkTypeMinLZSIMD:
		if bd == nil {
			dst = out
		}
		if err := decodeSIMDChunkDict(dst, payload, block, bd, typ == simdPhraseBlockType, ignoreCRC); err != nil {
			return nil, err
		}
	default:
		if !decodeMinLZBlock(dst, cl, block, typ, bd) {
			return nil, ErrCorrupt
		}
		toCRC := out
		if chunkType == chunkTypeMinLZCompressedDataCompCRC {
			toCRC = block
		}
		if !ignoreCRC && crc(toCRC) != checksum {
			return nil, ErrCRC
		}
	}
	return out, nil
}

// wrapLazyMainBlock adapts lazyMainBlock to the lazyBlock structure that
// SearchResult.PrevBlock() expects. decode() is deferred until PrevBlock()
// is actually called.
func wrapLazyMainBlock(lb *lazyMainBlock) *lazyBlock {
	return &lazyBlock{
		main:       lb.main,
		mainOffset: lb.offset,
		decompLen:  lb.uncompSize,
		maxBlock:   lb.maxBlock,
		simd:       lb.simd,
		dict:       lb.dict,
		ignoreCRC:  lb.ignoreCRC,
	}
}
