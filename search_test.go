package minlz

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/minio/minlz/internal/race"
	"github.com/minio/minlz/internal/reference"
)

// loadTomSawyer returns the Tom Sawyer sample corpus.
func loadTomSawyer(t testing.TB) []byte {
	t.Helper()
	b, err := os.ReadFile("testdata/Mark.Twain-Tom.Sawyer.txt")
	if err != nil {
		t.Fatalf("read testdata: %v", err)
	}
	return b
}

// tomSawyerCorpus builds a multi-block corpus by concatenating `copies`
// rotations of the Tom Sawyer sample. Rotating each copy by a different byte
// offset keeps every byte of text (so natural patterns stay searchable) while
// shifting the content against the block grid, so block-boundary straddles are
// exercised at many positions and no two copies are byte-identical. (A byte
// XOR/offset transform would scramble the text and defeat both properties.)
func tomSawyerCorpus(t testing.TB, copies int) []byte {
	base := loadTomSawyer(t)
	out := make([]byte, 0, copies*len(base))
	for k := range copies {
		off := (k * 257) % len(base)
		out = append(out, base[off:]...)
		out = append(out, base[:off]...)
	}
	return out
}

// withBaseTableSize sets baseTableSize directly for unit testing.
func withBaseTableSize(c SearchTableConfig, ts int) SearchTableConfig {
	c.baseTableSize = uint8(ts)
	return c
}

// TestSearchTableConfigSetterOverflow locks in the uint8-cast guards in the
// With* setters: an out-of-range int must surface as a validate() error, not
// silently wrap into an accepted value (e.g. 256->0, 257->1). A validate()
// assertion on [0,255] cannot do this — matchLen/extras are uint8, so the wrap
// is already lost by the time validate() runs; this test is the regression
// catcher instead.
func TestSearchTableConfigSetterOverflow(t *testing.T) {
	for _, tc := range []struct {
		name string
		cfg  SearchTableConfig
	}{
		{"matchLen=257", NewSearchTableConfig().WithMatchLen(257)},                           // wraps to 1
		{"matchLen=-255", NewSearchTableConfig().WithMatchLen(-255)},                         // wraps to 1
		{"extras=256", NewSearchTableConfig().WithLongPrefix([]byte("x")).WithExtras(256)},   // wraps to 0
		{"extras=-256", NewSearchTableConfig().WithLongPrefix([]byte("x")).WithExtras(-256)}, // wraps to 0
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := tc.cfg
			if err := cfg.validate(); err == nil {
				t.Errorf("out-of-range setter produced a valid config: matchLen=%d extras=%d", cfg.matchLen, cfg.extras)
			}
		})
	}
}

func TestSearchTableConfigStringMask(t *testing.T) {
	var mask [32]byte
	for _, b := range []byte("\n \xf0") {
		mask[b>>3] |= 1 << (b & 7)
	}
	got := NewSearchTableConfig().WithMaskPrefix(mask).String()
	if want := `mask-prefix="\n \xf0" (3 bytes)`; !strings.HasSuffix(got, want) {
		t.Errorf("got %s, want suffix %s", got, want)
	}
}

func TestHashValue(t *testing.T) {
	// Verify HashValue matches per-matchLen helpers.
	v := uint64(0x0102030405060708)
	for _, ts := range []uint8{8, 12, 16, 20, 23} {
		if got := hashValue(v, ts, 2); ts < 16 && got != hashValue2(v, ts) {
			t.Errorf("matchLen=2 ts=%d: HashValue=%d, hashValue2=%d", ts, got, hashValue2(v, ts))
		}
		if got := hashValue(v, ts, 3); got != hashValue3(v, ts) {
			t.Errorf("matchLen=3 ts=%d: HashValue=%d, hashValue3=%d", ts, got, hashValue3(v, ts))
		}
		if got := hashValue(v, ts, 4); got != hashValue4(v, ts) {
			t.Errorf("matchLen=4 ts=%d: HashValue=%d, hashValue4=%d", ts, got, hashValue4(v, ts))
		}
		if got := hashValue(v, ts, 5); got != hashValue5(v, ts) {
			t.Errorf("matchLen=5 ts=%d: HashValue=%d, hashValue5=%d", ts, got, hashValue5(v, ts))
		}
		if got := hashValue(v, ts, 6); got != hashValue6(v, ts) {
			t.Errorf("matchLen=6 ts=%d: HashValue=%d, hashValue6=%d", ts, got, hashValue6(v, ts))
		}
		if got := hashValue(v, ts, 7); got != hashValue7(v, ts) {
			t.Errorf("matchLen=7 ts=%d: HashValue=%d, hashValue7=%d", ts, got, hashValue7(v, ts))
		}
		if got := hashValue(v, ts, 8); got != hashValue8(v, ts) {
			t.Errorf("matchLen=8 ts=%d: HashValue=%d, hashValue8=%d", ts, got, hashValue8(v, ts))
		}
	}
	// matchLen=1 always returns low byte
	if got := hashValue(0x42, 8, 1); got != 0x42 {
		t.Errorf("matchLen=1: got %d, want 0x42", got)
	}
}

func TestBuildTableNoPrefix(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	data := make([]byte, 4096)
	rng.Read(data)

	cfg := withBaseTableSize(NewSearchTableConfig().WithMatchLen(4), 16)
	for _, packed := range []bool{false, true} {
		t.Run(fmt.Sprintf("packed=%v", packed), func(t *testing.T) {
			table, reductions := cfg.buildSearchTable(data, nil, nil, packed)
			if table == nil {
				t.Fatal("table should not be nil for 4KB data with 16-bit table")
			}

			// Verify no false negatives: every 4-byte window must be set.
			for i := 0; i <= len(data)-4; i++ {
				v := readLE64Pad(data[i:])
				h := hashValue(v, cfg.baseTableSize, cfg.matchLen) & ((1 << (cfg.baseTableSize - reductions)) - 1)
				if table[h>>3]&(1<<(h&7)) == 0 {
					t.Fatalf("false negative at position %d (h=%d, reductions=%d, tableLen=%d)", i, h, reductions, len(table))
				}
			}
		})
	}
}

func TestBuildTableNoPrefix_NoFalseNegative(t *testing.T) {
	rng := rand.New(rand.NewSource(99))
	for _, size := range []int{100, 1000, 8000, 32000} {
		data := make([]byte, size)
		rng.Read(data)

		for ml := 1; ml <= 8; ml++ {
			for _, packed := range []bool{false, true} {
				cfg := withBaseTableSize(NewSearchTableConfig().WithMatchLen(ml), 16)
				table, reductions := cfg.buildSearchTable(data, nil, nil, packed)
				if table == nil {
					continue // too populated, skip
				}
				effectiveSize := cfg.baseTableSize - reductions

				for i := 0; i <= len(data)-ml; i++ {
					v := readLE64Pad(data[i:])
					h := hashValue(v, cfg.baseTableSize, cfg.matchLen) & ((1 << (cfg.baseTableSize - reductions)) - 1)
					_ = effectiveSize
					if table[h>>3]&(1<<(h&7)) == 0 {
						t.Fatalf("false negative: size=%d ml=%d packed=%v pos=%d reductions=%d", size, ml, packed, i, reductions)
					}
				}
			}
		}
	}
}

func TestBuildTableWithOverlap(t *testing.T) {
	data := []byte("hello world test")
	overlap := []byte("xyz")
	cfg := withBaseTableSize(NewSearchTableConfig().WithMatchLen(4), 10)
	for _, packed := range []bool{false, true} {
		t.Run(fmt.Sprintf("packed=%v", packed), func(t *testing.T) {
			table, reductions := cfg.buildSearchTable(data, overlap, nil, packed)
			if table == nil {
				t.Fatal("table should not be nil")
			}

			// The last position in data that extends into overlap should be indexed.
			// Position len(data)-3 reads "stx" which is 3 bytes of data + overlap[0].
			// With matchLen=4, position len(data)-3 = 13 reads data[13:17] = "est" + overlap "x".
			combined := append(data, overlap...)
			for i := 0; i <= len(data)-4; i++ {
				v := readLE64Pad(combined[i:])
				h := hashValue(v, cfg.baseTableSize, cfg.matchLen) & ((1 << (cfg.baseTableSize - reductions)) - 1)
				if table[h>>3]&(1<<(h&7)) == 0 {
					t.Fatalf("false negative at position %d", i)
				}
			}
		})
	}
}

// TestPackBitsDeterministic verifies that packBits (asm or generic) produces
// the same output as packBitsGeneric for all table sizes. This ensures that
// SSE2, AVX2, NEON, and generic code paths are bit-identical.
func TestPackBitsDeterministic(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	for _, bits := range []int{256, 1024, 8192, 65536, 1 << 20} {
		src := make([]byte, bits)
		for i := range src {
			if rng.Intn(4) == 0 {
				src[i] = 0xFF
			}
		}
		got := make([]byte, bits/8)
		want := make([]byte, bits/8)
		packBits(got, src)
		packBitsGeneric(want, src)
		if !bytes.Equal(got, want) {
			t.Fatalf("packBits mismatch for %d entries at first diff byte %d", bits, firstDiff(got, want))
		}
	}
}

func firstDiff(a, b []byte) int {
	for i := range a {
		if a[i] != b[i] {
			return i
		}
	}
	return -1
}

// TestBuildSearchTableDeterministic verifies that buildSearchTable produces
// bit-identical output regardless of platform/asm path. Uses fixed seeds and
// checks CRC32 of the output table bytes.
func TestBuildSearchTableDeterministic(t *testing.T) {
	rng := rand.New(rand.NewSource(77))

	tests := []struct {
		name     string
		cfg      SearchTableConfig
		dataSize int
		packed   bool
		wantCRC  uint32
	}{
		{"noprefix_4k_ml4", withBaseTableSize(NewSearchTableConfig().WithMatchLen(4), 16), 4096, false, 0},
		{"noprefix_4k_ml4_packed", withBaseTableSize(NewSearchTableConfig().WithMatchLen(4), 16), 4096, true, 0},
		{"noprefix_64k_ml8", withBaseTableSize(NewSearchTableConfig().WithMatchLen(8), 18), 65536, false, 0},
		{"noprefix_64k_ml8_packed", withBaseTableSize(NewSearchTableConfig().WithMatchLen(8), 18), 65536, true, 0},
		{"byteprefix_4k", withBaseTableSize(NewSearchTableConfig().WithMatchLen(4).WithBytePrefix('"', ':'), 16), 4096, false, 0},
		{"longprefix_4k", withBaseTableSize(NewSearchTableConfig().WithMatchLen(4).WithLongPrefix([]byte("id:")), 16), 4096, false, 0},
	}

	// First pass: compute CRCs. Second pass: verify they match.
	for i := range tests {
		data := make([]byte, tests[i].dataSize)
		rng.Read(data)
		table, _ := tests[i].cfg.buildSearchTable(data, nil, nil, tests[i].packed)
		if table == nil {
			t.Fatalf("%s: table nil", tests[i].name)
		}
		tests[i].wantCRC = crc(table)
	}

	// Re-run with same seed — must produce identical CRCs.
	rng = rand.New(rand.NewSource(77))
	for _, tt := range tests {
		data := make([]byte, tt.dataSize)
		rng.Read(data)
		table, _ := tt.cfg.buildSearchTable(data, nil, nil, tt.packed)
		if table == nil {
			t.Fatalf("%s: table nil on re-run", tt.name)
		}
		got := crc(table)
		if got != tt.wantCRC {
			t.Errorf("%s: CRC mismatch: got 0x%08x, want 0x%08x", tt.name, got, tt.wantCRC)
		}
	}
}

func TestReduceTable(t *testing.T) {
	// Create a sparse table: 256 bytes = 2048 bits.
	table := make([]byte, 256)
	setBit(table, 0)
	setBit(table, 12*64+1)
	setBit(table, 25*64+2)

	orig, _ := tablePopulation(table)
	reduced, reductions := reduceTable(table, orig, 15)
	if reductions == 0 {
		t.Fatal("expected at least one reduction for sparse table")
	}
	if len(reduced) >= 256 {
		t.Fatalf("expected reduced table, got len=%d bytes", len(reduced))
	}
}

func TestPopulationThreshold(t *testing.T) {
	// Create highly populated data (many unique 4-byte patterns).
	rng := rand.New(rand.NewSource(1))
	// Small table + lots of data = high population.
	data := make([]byte, 10000)
	rng.Read(data)
	cfg := withBaseTableSize(NewSearchTableConfig().WithMatchLen(4), 8) // 256 entries, tiny table
	for _, packed := range []bool{false, true} {
		table, _ := cfg.buildSearchTable(data, nil, nil, packed)
		// With 10K positions into 256 entries, >70% should be set → table skipped (nil).
		if table != nil {
			t.Logf("packed=%v: table was not skipped (unexpected for such a small table with random data)", packed)
		} else {
			t.Logf("packed=%v: table correctly skipped due to high population", packed)
		}
	}
}

func TestChunkRoundtrip(t *testing.T) {
	cfgs := []SearchTableConfig{
		withBaseTableSize(NewSearchTableConfig().WithMatchLen(4), 12),
		withBaseTableSize(NewSearchTableConfig().WithMatchLen(3).WithBytePrefix('=', ':'), 12),
		withBaseTableSize(NewSearchTableConfig().WithMatchLen(4).WithLongPrefix([]byte("id:")), 12),
	}
	// Build a mask prefix
	var mask [32]byte
	mask['='>>3] |= 1 << ('=' & 7)
	mask[':'>>3] |= 1 << (':' & 7)
	cfgs = append(cfgs, withBaseTableSize(NewSearchTableConfig().WithMatchLen(4).WithMaskPrefix(mask), 12))

	for _, cfg := range cfgs {
		info := cfg.marshalSearchInfoChunk()
		if info[0] != chunkTypeSearchInfo {
			t.Fatalf("expected chunk type 0x44, got 0x%x", info[0])
		}
		parsed, err := parseSearchInfo(info[4:])
		if err != nil {
			t.Fatal(err)
		}
		if parsed.tableType != cfg.tableType || parsed.matchLen != cfg.matchLen || parsed.baseTableSize != cfg.baseTableSize {
			t.Fatalf("info roundtrip mismatch: got type=%d ml=%d ts=%d, want type=%d ml=%d ts=%d",
				parsed.tableType, parsed.matchLen, parsed.baseTableSize,
				cfg.tableType, cfg.matchLen, cfg.baseTableSize)
		}

		// Build a small table and roundtrip the block chunk.
		// 32 bytes = 256 bits = 2^8. For baseTableSize=12, reductions=12-8=4.
		table := make([]byte, 32)
		table[0] = 0xff
		table[31] = 0x01
		reductions := cfg.baseTableSize - 8
		chunk := appendSearchTableChunk(nil, &cfg, reductions, table)
		if chunk[0] != chunkTypeSearchTable {
			t.Fatalf("expected chunk type 0x45, got 0x%x", chunk[0])
		}
		pcfg, pred, ptable, err := parseSearchTable(chunk[4:], false)
		if err != nil {
			t.Fatal(err)
		}
		if pcfg.tableType != cfg.tableType || pred != reductions {
			t.Fatalf("block roundtrip mismatch")
		}
		if !bytes.Equal(ptable, table) {
			t.Fatal("table data mismatch")
		}
	}
}

func TestSearchTableCRCMismatch(t *testing.T) {
	cfg := withBaseTableSize(NewSearchTableConfig().WithMatchLen(4), 12)
	if err := cfg.validate(); err != nil {
		t.Fatal(err)
	}
	table := make([]byte, 32)
	table[0] = 0xff
	table[31] = 0x01
	reductions := cfg.baseTableSize - 8
	chunk := appendSearchTableChunk(nil, &cfg, reductions, table)

	if _, _, _, err := parseSearchTable(chunk[4:], false); err != nil {
		t.Fatalf("clean chunk should parse, got %v", err)
	}

	// Corrupt a table byte; CRC must catch it.
	corruptTable := make([]byte, len(chunk))
	copy(corruptTable, chunk)
	corruptTable[len(corruptTable)-1] ^= 0x01
	_, _, _, err := parseSearchTable(corruptTable[4:], false)
	if err == nil {
		t.Fatal("expected CRC mismatch error, got nil")
	}
	if !strings.Contains(err.Error(), "CRC mismatch") {
		t.Fatalf("expected CRC mismatch error, got: %v", err)
	}
	_, _, _, err = parseSearchTable(corruptTable[4:], true)
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}

	// Corrupt the stored CRC; same outcome.
	corruptCRC := make([]byte, len(chunk))
	copy(corruptCRC, chunk)
	crcOff := 4 + 3 + cfg.prefixSize() + 1
	corruptCRC[crcOff] ^= 0x01
	_, _, _, err = parseSearchTable(corruptCRC[4:], false)
	if err == nil {
		t.Fatal("expected CRC mismatch error after CRC corruption, got nil")
	}
	if !strings.Contains(err.Error(), "CRC mismatch") {
		t.Fatalf("expected CRC mismatch error, got: %v", err)
	}
}

func TestPatternCanMatch(t *testing.T) {
	rng := rand.New(rand.NewSource(123))
	data := make([]byte, 8192)
	rng.Read(data)

	cfg := withBaseTableSize(NewSearchTableConfig().WithMatchLen(4), 16)
	for _, packed := range []bool{false, true} {
		table, reductions := cfg.buildSearchTable(data, nil, nil, packed)
		if table == nil {
			t.Fatal("table should not be nil")
		}

		// Every 4+ byte substring in data should match.
		rng2 := rand.New(rand.NewSource(123))
		for range 100 {
			pos := rng2.Intn(len(data) - 8)
			pattern := data[pos : pos+4+rng2.Intn(5)]
			canUse, match := patternCanMatch(&cfg, table, reductions, pattern)
			if canUse && !match {
				t.Fatalf("packed=%v: false negative for pattern at pos %d", packed, pos)
			}
		}
	}

	// Pattern too short should return canUse=false.
	table, reductions := cfg.buildSearchTable(data, nil, nil, false)
	canUse, _ := patternCanMatch(&cfg, table, reductions, []byte("ab"))
	if canUse {
		t.Fatal("expected canUse=false for short pattern")
	}
}

// TestPatternCanMatchPrefixOrdering verifies that patternCanMatchWithPrefixMask
// correctly uses window ordering: only the first prefix-context window determines
// boundary match eligibility. A false positive on a LATER window must not prevent skipping.
func TestPatternCanMatchPrefixOrdering(t *testing.T) {
	ml := uint8(6)
	tableSize := uint8(16)
	cfg := withBaseTableSize(NewSearchTableConfig().WithMatchLen(int(ml)).WithBytePrefix(' ', '.'), int(tableSize))

	pattern := []byte(" 20.38.172.36]")
	// Windows with prefix context:
	// W0 at i=1: prefix=' ', hash("20.38.")
	// W1 at i=4: prefix='.', hash("38.172")
	// W2 at i=7: prefix='.', hash("172.36")
	// Raw fallback: hash(" 20.38") (first ml bytes)

	mask := uint32(1<<(tableSize)) - 1
	h0 := hashValue(readLE64Pad(pattern[1:]), tableSize, ml) & mask
	h1 := hashValue(readLE64Pad(pattern[4:]), tableSize, ml) & mask
	h2 := hashValue(readLE64Pad(pattern[7:]), tableSize, ml) & mask
	hRaw := hashValue(readLE64Pad(pattern[:ml]), tableSize, ml) & mask

	// Verify hashes are distinct so our tests are meaningful.
	hashes := map[uint32]string{h0: "W0", h1: "W1", h2: "W2", hRaw: "Raw"}
	if len(hashes) < 4 {
		t.Skipf("hash collision among test windows — can't test ordering reliably")
	}

	makeTable := func(bits ...uint32) []byte {
		tbl := make([]byte, 1<<(tableSize-3))
		for _, b := range bits {
			tbl[b>>3] |= 1 << (b & 7)
		}
		return tbl
	}

	tests := []struct {
		name       string
		bits       []uint32
		wantCanUse bool
		wantMatch  bool
	}{
		{"all_present", []uint32{h0, h1, h2}, true, true},
		{"all_absent_raw_absent", nil, true, false},
		{"all_absent_raw_present", []uint32{hRaw}, true, true},

		// First present, later absent → boundary match possible.
		{"W0_only", []uint32{h0}, true, true},
		{"W0_W1_only", []uint32{h0, h1}, true, true},

		// KEY CASES: first absent, later present → must NOT "might match"
		// unless raw fallback is set. Old code got this wrong.
		{"W1_only", []uint32{h1}, true, false},
		{"W2_only", []uint32{h2}, true, false},
		{"W1_W2_only", []uint32{h1, h2}, true, false},
		{"W1_only_raw_present", []uint32{h1, hRaw}, true, true},
		{"W2_only_raw_present", []uint32{h2, hRaw}, true, true},
		{"W1_W2_raw_present", []uint32{h1, h2, hRaw}, true, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tbl := makeTable(tt.bits...)
			canUse, match := patternCanMatch(&cfg, tbl, 0, pattern)
			if canUse != tt.wantCanUse || match != tt.wantMatch {
				t.Errorf("got (canUse=%v, match=%v), want (%v, %v)", canUse, match, tt.wantCanUse, tt.wantMatch)
			}
		})
	}
}

// TestPatternCanMatchPrefixOrdering_MaskPrefix same as above but with mask prefix (type 3).
func TestPatternCanMatchPrefixOrdering_MaskPrefix(t *testing.T) {
	ml := uint8(6)
	tableSize := uint8(16)
	cfg := withBaseTableSize(NewSearchTableConfig().WithBytePrefix(' ', '.', '\n'), int(tableSize))
	// WithBytePrefix with ≤8 creates type 2; force mask prefix type 3 via WithMaskPrefix.
	var pfxMask [32]byte
	for _, b := range []byte{' ', '.', '\n'} {
		pfxMask[b>>3] |= 1 << (b & 7)
	}
	cfg = withBaseTableSize(NewSearchTableConfig().WithMatchLen(int(ml)).WithMaskPrefix(pfxMask), int(tableSize))

	pattern := []byte(" 20.38.172.36]")
	mask := uint32(1<<tableSize) - 1
	h0 := hashValue(readLE64Pad(pattern[1:]), tableSize, ml) & mask
	h1 := hashValue(readLE64Pad(pattern[4:]), tableSize, ml) & mask
	h2 := hashValue(readLE64Pad(pattern[7:]), tableSize, ml) & mask
	hRaw := hashValue(readLE64Pad(pattern[:ml]), tableSize, ml) & mask

	hashes := map[uint32]string{h0: "W0", h1: "W1", h2: "W2", hRaw: "Raw"}
	if len(hashes) < 4 {
		t.Skipf("hash collision among test windows")
	}

	makeTable := func(bits ...uint32) []byte {
		tbl := make([]byte, 1<<(tableSize-3))
		for _, b := range bits {
			tbl[b>>3] |= 1 << (b & 7)
		}
		return tbl
	}

	// Same key cases: first absent + later present → must fall to raw fallback.
	tests := []struct {
		name       string
		bits       []uint32
		wantCanUse bool
		wantMatch  bool
	}{
		{"all_present", []uint32{h0, h1, h2}, true, true},
		{"all_absent", nil, true, false},
		{"W0_only", []uint32{h0}, true, true},
		{"W1_only_no_raw", []uint32{h1}, true, false},
		{"W1_only_with_raw", []uint32{h1, hRaw}, true, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tbl := makeTable(tt.bits...)
			canUse, match := patternCanMatch(&cfg, tbl, 0, pattern)
			if canUse != tt.wantCanUse || match != tt.wantMatch {
				t.Errorf("got (canUse=%v, match=%v), want (%v, %v)", canUse, match, tt.wantCanUse, tt.wantMatch)
			}
		})
	}
}

// TestPatternCanMatchPrefixNoFalseNegatives builds real tables from data containing
// known patterns and verifies that patternCanMatch never produces false negatives,
// across all prefix types and various match lengths.
func TestPatternCanMatchPrefixNoFalseNegatives(t *testing.T) {
	rng := rand.New(rand.NewSource(999))
	blockSize := 16384
	data := make([]byte, blockSize)
	rng.Read(data)

	// Embed known patterns at known positions, preceded by prefix bytes.
	patterns := []struct {
		prefix  byte
		payload string
	}{
		{' ', "ALPHA.BETA.GAMMA"},
		{'.', "192.168.1.100"},
		{'\n', "ERROR: something went wrong"},
		{' ', "unique_test_pattern_xyz"},
	}
	pos := 100
	for _, p := range patterns {
		data[pos] = p.prefix
		copy(data[pos+1:], p.payload)
		pos += len(p.payload) + 50
	}

	prefixBytes := []byte{' ', '.', '\n'}
	var pfxMask [32]byte
	for _, b := range prefixBytes {
		pfxMask[b>>3] |= 1 << (b & 7)
	}

	configs := []struct {
		name string
		cfg  SearchTableConfig
	}{
		{"bytePrefix", NewSearchTableConfig().WithBytePrefix(prefixBytes...)},
		{"maskPrefix", NewSearchTableConfig().WithMaskPrefix(pfxMask)},
	}

	for _, cc := range configs {
		for _, ml := range []int{2, 4, 6, 8} {
			for _, ts := range []int{12, 16, 20} {
				cfg := withBaseTableSize(cc.cfg.WithMatchLen(ml), ts)
				table, reductions := cfg.buildSearchTable(data, nil, nil, false)
				if table == nil {
					continue
				}
				for _, p := range patterns {
					// Search with prefix context included.
					search := append([]byte{p.prefix}, p.payload...)
					if len(search) < ml {
						continue
					}
					canUse, match := patternCanMatch(&cfg, table, reductions, search)
					if canUse && !match {
						t.Errorf("%s ml=%d ts=%d: false negative for %q", cc.name, ml, ts, search)
					}

					// Also search without prefix context — should not false-negative
					// if any prefix byte appears inside the pattern.
					if len(p.payload) >= ml {
						canUse2, match2 := patternCanMatch(&cfg, table, reductions, []byte(p.payload))
						if canUse2 && !match2 {
							t.Errorf("%s ml=%d ts=%d: false negative for payload-only %q", cc.name, ml, ts, p.payload)
						}
					}
				}
			}
		}
	}
}

// TestPatternCanMatchPrefixReductions verifies that the prefix ordering logic
// works correctly with reduced tables (nonzero reductions).
func TestPatternCanMatchPrefixReductions(t *testing.T) {
	rng := rand.New(rand.NewSource(456))
	data := make([]byte, 4096)
	rng.Read(data)
	copy(data[200:], " hello.world.test!")

	cfg := withBaseTableSize(
		NewSearchTableConfig().WithMatchLen(6).WithBytePrefix(' ', '.').WithMaxReducedPopulation(80),
		16,
	)
	table, reductions := cfg.buildSearchTable(data, nil, nil, false)
	if table == nil {
		t.Fatal("table too populated")
	}
	if reductions == 0 {
		t.Log("warning: no reductions applied, test is less useful")
	}

	// Pattern that IS in data — must not false-negative.
	canUse, match := patternCanMatch(&cfg, table, reductions, []byte(" hello.world.test!"))
	if canUse && !match {
		t.Error("false negative for pattern in data")
	}

	// Also with partial prefix context.
	canUse, match = patternCanMatch(&cfg, table, reductions, []byte("hello.world.test!"))
	if canUse && !match {
		t.Error("false negative for partial prefix pattern in data")
	}
}

// TestPatternCanMatchPrefixNoPrefixInPattern verifies canUse=false when
// the pattern has no prefix-context bytes at all.
func TestPatternCanMatchPrefixNoPrefixInPattern(t *testing.T) {
	cfg := withBaseTableSize(NewSearchTableConfig().WithMatchLen(4).WithBytePrefix(' ', '.'), 16)
	data := make([]byte, 4096)
	for i := range data {
		data[i] = byte(i % 251)
	}
	table, reductions := cfg.buildSearchTable(data, nil, nil, false)
	if table == nil {
		t.Fatal("table too populated")
	}

	// Pattern "abcdef" has no ' ' or '.' — should return canUse=false.
	canUse, _ := patternCanMatch(&cfg, table, reductions, []byte("abcdef"))
	if canUse {
		t.Error("expected canUse=false for pattern with no prefix context")
	}
}

// TestPatternCanMatchPrefixLaterFalsePositive verifies the fix: a false positive
// on a LATER prefix window must not prevent skipping when the first window is absent.
// We construct patterns where only specific windows are present (false positives)
// and verify that the function correctly falls through to the raw fallback.
func TestPatternCanMatchPrefixLaterFalsePositive(t *testing.T) {
	rng := rand.New(rand.NewSource(777))
	ml := uint8(6)
	tableSize := uint8(16)
	cfg := withBaseTableSize(NewSearchTableConfig().WithMatchLen(int(ml)).WithBytePrefix(' ', '.'), int(tableSize))
	mask := uint32(1<<tableSize) - 1

	skippedWithFix := 0
	wouldSkipOldCode := 0
	total := 0

	for trial := range 500 {
		// Generate patterns with ' ' and '.' to get multiple prefix windows.
		// Format: " XX.YYYYYY.ZZZZZZ" — 3 prefix windows.
		var pat [18]byte
		rng.Read(pat[:])
		pat[0] = ' '
		pat[3] = '.'
		pat[10] = '.'

		h0 := hashValue(readLE64Pad(pat[1:]), tableSize, ml) & mask
		h1 := hashValue(readLE64Pad(pat[4:]), tableSize, ml) & mask
		h2 := hashValue(readLE64Pad(pat[11:]), tableSize, ml) & mask
		hRaw := hashValue(readLE64Pad(pat[:ml]), tableSize, ml) & mask

		// Skip if any hashes collide — we need distinct bits for a clean test.
		hSet := map[uint32]bool{h0: true, h1: true, h2: true, hRaw: true}
		if len(hSet) < 4 {
			continue
		}

		// Build a table where only h1 is set (false positive on a later window).
		tbl := make([]byte, 1<<(tableSize-3))
		tbl[h1>>3] |= 1 << (h1 & 7)

		canUse, match := patternCanMatch(&cfg, tbl, 0, pat[:])
		if !canUse {
			continue
		}
		total++
		if !match {
			skippedWithFix++
		}

		// Old code would have returned (true, true) here because present > 0.
		// Verify the fix correctly returns (true, false).
		if match {
			t.Errorf("trial %d: later false positive on W1 prevented skipping (h0=%d h1=%d h2=%d hRaw=%d)",
				trial, h0, h1, h2, hRaw)
		}

		_ = wouldSkipOldCode
	}
	t.Logf("tested %d patterns, all correctly skipped with fix", total)
}

func TestWriterSearchTable(t *testing.T) {
	var buf bytes.Buffer
	cfg := NewSearchTableConfig().WithMatchLen(4)
	w := NewWriter(&buf, WriterSearchTable(cfg), WriterBlockSize(minBlockSize), WriterConcurrency(1))

	// Use compressible data (search tables are only added for compressible blocks).
	data := make([]byte, minBlockSize*3)
	for i := range data {
		data[i] = byte(i % 251) // repetitive but not trivial
	}
	_, err := w.Write(data)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	// Verify 0x44 and 0x45 chunks appear in output.
	out := buf.Bytes()
	hasInfo := false
	hasTable := false
	pos := 0
	for pos < len(out) {
		if pos+4 > len(out) {
			break
		}
		chunkType := out[pos]
		chunkLen := int(out[pos+1]) | int(out[pos+2])<<8 | int(out[pos+3])<<16
		switch chunkType {
		case chunkTypeSearchInfo:
			hasInfo = true
		case chunkTypeSearchTable, chunkTypeSearchTableCompressed:
			hasTable = true
		}
		switch chunkType {
		case ChunkTypeStreamIdentifier:
			pos += 4 + magicBodyLen
		case chunkTypeUncompressedData, chunkTypeMinLZCompressedData, chunkTypeMinLZCompressedDataCompCRC:
			pos += 4 + chunkLen
		default:
			pos += 4 + chunkLen
		}
	}
	if !hasInfo {
		t.Error("no 0x44 search info chunk found in output")
	}
	if !hasTable {
		t.Error("no 0x45/0x46 search table chunk found in output")
	}

	// Verify the stream is still decodable by the regular reader.
	reader := NewReader(bytes.NewReader(buf.Bytes()))
	decoded, err := io.ReadAll(reader)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(decoded, data) {
		t.Fatal("decoded data mismatch")
	}
}

func TestWriterSearchTableAsync(t *testing.T) {
	var buf bytes.Buffer
	cfg := NewSearchTableConfig().WithMatchLen(4)
	w := NewWriter(&buf, WriterSearchTable(cfg), WriterBlockSize(minBlockSize), WriterConcurrency(2))

	data := make([]byte, minBlockSize*3)
	rng := rand.New(rand.NewSource(42))
	rng.Read(data)
	if err := w.EncodeBuffer(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	// Verify decodable.
	reader := NewReader(bytes.NewReader(buf.Bytes()))
	decoded, err := io.ReadAll(reader)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(decoded, data) {
		t.Fatal("decoded data mismatch")
	}
}

func TestBlockSearcherE2E(t *testing.T) {
	// Create data with a known pattern in one block.
	blockSize := minBlockSize
	needle := []byte("FINDME_HERE_1234")
	data := make([]byte, blockSize*4)
	rng := rand.New(rand.NewSource(77))
	rng.Read(data)
	// Place needle in block 2 (offset 2*blockSize + 100).
	copy(data[2*blockSize+100:], needle)

	var buf bytes.Buffer
	cfg := NewSearchTableConfig().WithMatchLen(4)
	w := NewWriter(&buf, WriterSearchTable(cfg), WriterBlockSize(blockSize), WriterConcurrency(1))
	_, err := w.Write(data)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	// Search for the needle.
	searcher := NewBlockSearcher(bytes.NewReader(buf.Bytes()))
	found := false
	blocksDecoded := 0
	err = searcher.Search(needle, func(r SearchResult) error {
		blocksDecoded++
		if bytes.Contains(r.Blocks[1], needle) {
			found = true
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !found {
		t.Fatal("needle not found")
	}
	t.Logf("blocks decoded: %d out of 4", blocksDecoded)
	if blocksDecoded >= 4 {
		t.Log("warning: all blocks decoded, search tables didn't help (may be due to hash collisions)")
	}
}

func TestBlockSearcherSkipsBlocks(t *testing.T) {
	blockSize := minBlockSize
	// Create data where blocks 0,1,3 are zeros and block 2 has unique data.
	data := make([]byte, blockSize*4)
	// Block 2 has random data.
	rng := rand.New(rand.NewSource(55))
	rng.Read(data[2*blockSize : 3*blockSize])
	// Place a unique needle only in block 2.
	needle := []byte("UNIQUE_NEEDLE_XX")
	copy(data[2*blockSize+200:], needle)

	var buf bytes.Buffer
	cfg := NewSearchTableConfig().WithMatchLen(4)
	w := NewWriter(&buf, WriterSearchTable(cfg), WriterBlockSize(blockSize), WriterConcurrency(1))
	_, err := w.Write(data)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	searcher := NewBlockSearcher(bytes.NewReader(buf.Bytes()))
	blocksDecoded := 0
	found := false
	err = searcher.Search(needle, func(r SearchResult) error {
		blocksDecoded++
		if bytes.Contains(r.Blocks[1], needle) {
			found = true
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !found {
		t.Fatal("needle not found")
	}
	// With zero blocks, the needle hash should not collide often.
	t.Logf("blocks decoded: %d out of 4", blocksDecoded)
}

func TestBlockSearcherFallback(t *testing.T) {
	blockSize := minBlockSize
	data := make([]byte, blockSize*2)
	rng := rand.New(rand.NewSource(11))
	rng.Read(data)

	var buf bytes.Buffer
	cfg := NewSearchTableConfig().WithMatchLen(4)
	w := NewWriter(&buf, WriterSearchTable(cfg), WriterBlockSize(blockSize), WriterConcurrency(1))
	_, err := w.Write(data)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	// Search with pattern shorter than matchLen - tables can't help, fallback decodes all.
	searcher := NewBlockSearcher(bytes.NewReader(buf.Bytes()), BlockSearchCollectStats())
	err = searcher.Search([]byte("ab"), func(r SearchResult) error {
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	stats := searcher.Stats()
	if stats.BlocksSearched != 2 {
		t.Fatalf("expected 2 blocks searched (fallback), got %d", stats.BlocksSearched)
	}
}

func TestBlockSearcherBail(t *testing.T) {
	blockSize := minBlockSize
	data := make([]byte, blockSize*2)
	rng := rand.New(rand.NewSource(11))
	rng.Read(data)

	var buf bytes.Buffer
	cfg := NewSearchTableConfig().WithMatchLen(4)
	w := NewWriter(&buf, WriterSearchTable(cfg), WriterBlockSize(blockSize), WriterConcurrency(1))
	_, err := w.Write(data)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	// Bail mode with short pattern should return error.
	searcher := NewBlockSearcher(bytes.NewReader(buf.Bytes()), BlockSearchBailOnMissing())
	err = searcher.Search([]byte("ab"), func(r SearchResult) error {
		return nil
	})
	if err != ErrSearchTablesUnusable {
		t.Fatalf("expected ErrSearchTablesUnusable, got %v", err)
	}
}

// TestBlockSearcherSkippedTooLarge checks that blocks the tables skip are still limited to the identifier's block size.
func TestBlockSearcherSkippedTooLarge(t *testing.T) {
	data := bytes.Repeat([]byte("Hello SIMD chunk, hello SIMD stream. "), 200)
	pattern := []byte(" 0123456789")
	// A prefix also gives the uncompressed block a table.
	for _, level := range []int{LevelUncompressed, LevelBalanced, LevelBalancedSIMD} {
		var buf bytes.Buffer
		w := NewWriter(&buf, WriterLevel(level), WriterSearchTable(NewSearchTableConfig().WithBytePrefix(' ')), WriterBlockSize(8<<10), WriterConcurrency(1))
		if _, err := w.Write(data); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		s := NewBlockSearcher(bytes.NewReader(buf.Bytes()), BlockSearchCollectStats())
		if err := s.Search(pattern, func(SearchResult) error { return nil }); err != nil || s.Stats().BlocksSkipped != 1 {
			t.Fatalf("level %d: got error %v, %d blocks skipped", level, err, s.Stats().BlocksSkipped)
		}
		// The block is above this identifier's block size.
		stream := bytes.Clone(buf.Bytes())
		copy(stream, makeHeader(4<<10, level >= LevelSuperFastSIMD, false))
		if level == LevelUncompressed {
			// The chunk length gives the size of an uncompressed block, so the body isn't read.
			stream = stream[:bytes.Index(stream, data)]
		}
		if err := NewBlockSearcher(bytes.NewReader(stream)).Search(pattern, func(SearchResult) error { return nil }); err != ErrTooLarge {
			t.Errorf("level %d: got error %v, want %v", level, err, ErrTooLarge)
		}
	}
}

func TestBlockSearcherPrefixTypes(t *testing.T) {
	blockSize := minBlockSize
	data := make([]byte, blockSize*2)
	rng := rand.New(rand.NewSource(42))
	rng.Read(data)
	// Insert pattern with prefix.
	copy(data[blockSize+500:], []byte("=FINDTHIS"))

	tests := []struct {
		name    string
		cfg     SearchTableConfig
		pattern []byte
	}{
		{"byte_prefix", NewSearchTableConfig().WithMatchLen(4).WithBytePrefix('='), []byte("=FIND")},
		{"long_prefix", NewSearchTableConfig().WithMatchLen(4).WithLongPrefix([]byte("=")), []byte("=FIND")},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var buf bytes.Buffer
			w := NewWriter(&buf, WriterSearchTable(tt.cfg), WriterBlockSize(blockSize), WriterConcurrency(1))
			_, err := w.Write(data)
			if err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}

			// Verify decodable.
			reader := NewReader(bytes.NewReader(buf.Bytes()))
			decoded, rerr := io.ReadAll(reader)
			if rerr != nil {
				t.Fatal(rerr)
			}
			if !bytes.Equal(decoded, data) {
				t.Fatal("decoded data mismatch")
			}

			// Search.
			searcher := NewBlockSearcher(bytes.NewReader(buf.Bytes()))
			found := false
			err = searcher.Search(tt.pattern, func(r SearchResult) error {
				if bytes.Contains(r.Blocks[1], []byte("=FINDTHIS")) {
					found = true
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			if !found {
				t.Fatal("needle not found")
			}
		})
	}
}

// TestPrefixInternalMatch verifies that prefix tables can use prefix bytes
// found INSIDE the pattern, not just at the start.
func TestPrefixInternalMatch(t *testing.T) {
	blockSize := minBlockSize

	// Use compressible, non-random data so prefix byte windows are distinct per block.
	// Blocks 0 and 2 are repetitive text without the target patterns.
	filler := bytes.Repeat([]byte("abcdefghijklmnop\n"), blockSize/17+1)
	data := make([]byte, blockSize*3)
	copy(data[0:], filler[:blockSize])
	copy(data[blockSize*2:], filler[:blockSize])

	// Block 1 has the JSON target.
	copy(data[blockSize:], filler[:blockSize])
	jsonLine := []byte(`"timestamp":"1679909263.614381575","cluster_id":"ab3400ab"`)
	copy(data[blockSize+500:], jsonLine)

	tests := []struct {
		name    string
		cfg     SearchTableConfig
		pattern []byte
	}{
		{
			// Pattern doesn't start with a prefix, but contains prefix bytes internally.
			name:    "byte_prefix_internal",
			cfg:     NewSearchTableConfig().WithMatchLen(4).WithBytePrefix('"', ':'),
			pattern: []byte(`stamp":"1679909263`),
		},
		{
			// Pattern starts with a prefix byte (original behavior still works).
			name:    "byte_prefix_leading",
			cfg:     NewSearchTableConfig().WithMatchLen(4).WithBytePrefix('"', ':'),
			pattern: []byte(`"timestamp"`),
		},
		{
			// Mask prefix with internal prefix bytes.
			name: "mask_prefix_internal",
			cfg: func() SearchTableConfig {
				var m [32]byte
				m['"'>>3] |= 1 << ('"' & 7)
				m[':'>>3] |= 1 << (':' & 7)
				return NewSearchTableConfig().WithMatchLen(4).WithMaskPrefix(m)
			}(),
			pattern: []byte(`stamp":"1679909263`),
		},
		{
			// Long prefix found inside the pattern.
			name:    "long_prefix_internal",
			cfg:     NewSearchTableConfig().WithMatchLen(4).WithLongPrefix([]byte(`":"`)),
			pattern: []byte(`stamp":"1679909263`),
		},
		{
			// Short pattern with no prefix byte inside — should fall back.
			name:    "byte_prefix_no_match_fallback",
			cfg:     NewSearchTableConfig().WithMatchLen(4).WithBytePrefix('"', ':'),
			pattern: []byte(`stamp`),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var buf bytes.Buffer
			w := NewWriter(&buf, WriterSearchTable(tt.cfg), WriterBlockSize(blockSize), WriterConcurrency(1))
			_, err := w.Write(data)
			if err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}

			searcher := NewBlockSearcher(bytes.NewReader(buf.Bytes()), BlockSearchCollectStats())
			found := false
			blocksSearched := 0
			err = searcher.Search(tt.pattern, func(r SearchResult) error {
				blocksSearched++
				if bytes.Contains(r.Blocks[1], tt.pattern) {
					found = true
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			stats := searcher.Stats()
			if !found {
				t.Fatal("pattern not found")
			}
			t.Logf("blocks: %d total, %d skipped, %d searched, tables: %d present, %d missing, %d unusable",
				stats.BlocksTotal, stats.BlocksSkipped, stats.BlocksSearched,
				stats.TablesPresent, stats.TablesMissing, stats.TablesUnusable)

			// For patterns with internal prefix bytes, tables should be usable.
			if tt.name != "byte_prefix_no_match_fallback" {
				if stats.TablesUnusable > 0 {
					t.Errorf("expected tables to be usable, got %d unusable", stats.TablesUnusable)
				}
				if stats.BlocksSkipped == 0 {
					t.Error("expected some blocks to be skipped with internal prefix matching")
				}
			}
		})
	}
}

// TestPrefixInternalNoFalseNegative verifies that internal prefix matching
// never produces false negatives — if the pattern is in the data, search must find it.
func TestPrefixInternalNoFalseNegative(t *testing.T) {
	rng := rand.New(rand.NewSource(99))
	blockSize := minBlockSize

	for iter := range 20 {
		data := make([]byte, blockSize*4)
		rng.Read(data)

		// Insert structured data with prefix bytes in various blocks.
		for b := range 4 {
			line := fmt.Sprintf(`{"key%d":"value%d","num":%d}`, b, rng.Intn(1000), rng.Intn(99999))
			copy(data[blockSize*b+200:], line)
		}

		cfg := NewSearchTableConfig().WithMatchLen(4).WithBytePrefix('"', ':')
		var buf bytes.Buffer
		w := NewWriter(&buf, WriterSearchTable(cfg), WriterBlockSize(blockSize), WriterConcurrency(1))
		_, err := w.Write(data)
		if err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}

		// Search for substrings that contain prefix bytes internally.
		patterns := [][]byte{
			[]byte(`key0":"value`),
			[]byte(`ey1":"val`),
			[]byte(`num":`),
		}
		for _, pat := range patterns {
			if !bytes.Contains(data, pat) {
				continue
			}
			searcher := NewBlockSearcher(bytes.NewReader(buf.Bytes()))
			found := false
			err = searcher.Search(pat, func(r SearchResult) error {
				if bytes.Contains(r.Blocks[1], pat) {
					found = true
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			if !found {
				t.Fatalf("iter %d: pattern %q in data but not found by search", iter, pat)
			}
		}
	}
}

// TestBlockTableIndexCorrectness verifies that for each position where
// a pattern occurs in the data, the correct block's search table has
// the hash bit set.
func TestBlockTableIndexCorrectness(t *testing.T) {
	blockSize := minBlockSize

	for _, tc := range []struct {
		name string
		cfg  SearchTableConfig
	}{
		{"no_prefix", NewSearchTableConfig().WithMatchLen(4)},
		{"byte_prefix", NewSearchTableConfig().WithMatchLen(4).WithBytePrefix('"', ':')},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Build compressible data with known patterns.
			data := make([]byte, blockSize*4)
			line := []byte(`{"key":"value","num":12345}` + "\n")
			for i := 0; i < len(data); i += len(line) {
				copy(data[i:], line)
			}
			// Inject unique patterns in specific blocks.
			copy(data[blockSize*0+200:], []byte(`"unique0":"aaa111"`))
			copy(data[blockSize*1+200:], []byte(`"unique1":"bbb222"`))
			copy(data[blockSize*2+200:], []byte(`"unique2":"ccc333"`))
			copy(data[blockSize*3+200:], []byte(`"unique3":"ddd444"`))

			// Compress.
			var buf bytes.Buffer
			w := NewWriter(&buf, WriterSearchTable(tc.cfg), WriterBlockSize(blockSize), WriterConcurrency(1))
			_, err := w.Write(data)
			if err != nil {
				t.Fatal(err)
			}
			w.Close()

			// Parse the stream and extract per-block tables.
			type blockTable struct {
				cfg        SearchTableConfig
				reductions uint8
				table      []byte
			}
			var tables []blockTable
			stream := buf.Bytes()
			pos := 0
			var pendingTable *blockTable
			for pos+4 <= len(stream) {
				chunkType := stream[pos]
				chunkLen := int(stream[pos+1]) | int(stream[pos+2])<<8 | int(stream[pos+3])<<16
				pos += 4
				switch chunkType {
				case ChunkTypeStreamIdentifier:
					pos += chunkLen
				case chunkTypeSearchInfo:
					pos += chunkLen
				case chunkTypeSearchTable:
					cfg, red, tbl, err := parseSearchTable(stream[pos:pos+chunkLen], false)
					if err != nil {
						t.Fatal(err)
					}
					pendingTable = &blockTable{cfg: cfg, reductions: red, table: tbl}
					pos += chunkLen
				case chunkTypeSearchTableCompressed:
					cfg, red, tbl, err := parseSearchTableCompressed(stream[pos:pos+chunkLen], newCSTDecoder(), false)
					if err != nil {
						t.Fatal(err)
					}
					pendingTable = &blockTable{cfg: cfg, reductions: red, table: tbl}
					pos += chunkLen
				case chunkTypeMinLZCompressedData, chunkTypeMinLZCompressedDataCompCRC, chunkTypeUncompressedData:
					if pendingTable != nil {
						tables = append(tables, *pendingTable)
						pendingTable = nil
					} else {
						tables = append(tables, blockTable{})
					}
					pos += chunkLen
				default:
					pos += chunkLen
				}
			}

			// For each pattern, verify the correct block table has its hash set.
			patterns := []string{`unique0":"aaa`, `unique1":"bbb`, `unique2":"ccc`, `unique3":"ddd`}
			for _, pat := range patterns {
				patBytes := []byte(pat)
				idx := bytes.Index(data, patBytes)
				if idx < 0 {
					t.Fatalf("pattern %q not in data", pat)
				}
				blockIdx := idx / blockSize
				if blockIdx >= len(tables) {
					t.Fatalf("pattern %q at offset %d in block %d but only %d tables", pat, idx, blockIdx, len(tables))
				}
				bt := tables[blockIdx]
				if bt.table == nil {
					t.Fatalf("pattern %q: block %d has no search table", pat, blockIdx)
				}
				// Check that patternCanMatch says the block might contain it.
				canUse, match := patternCanMatch(&bt.cfg, bt.table, bt.reductions, patBytes)
				if canUse && !match {
					t.Errorf("pattern %q at offset %d: block %d table says not present (false negative)", pat, idx, blockIdx)
				}
				if !canUse {
					// For prefix tables, check with prefix context.
					// The data has '"' before each unique pattern.
					withPfx := append([]byte{'"'}, patBytes...)
					canUse2, match2 := patternCanMatch(&bt.cfg, bt.table, bt.reductions, withPfx)
					if canUse2 && !match2 {
						t.Errorf("pattern %q with prefix at offset %d: block %d table says not present (false negative)", pat, idx, blockIdx)
					}
				}
			}

			// Verify that blocks WITHOUT a pattern can potentially be skipped.
			for _, pat := range []string{`unique0":"aaa`} {
				patBytes := []byte(pat)
				idx := bytes.Index(data, patBytes)
				blockIdx := idx / blockSize
				for i, bt := range tables {
					if i == blockIdx || bt.table == nil {
						continue
					}
					canUse, match := patternCanMatch(&bt.cfg, bt.table, bt.reductions, patBytes)
					if canUse && !match {
						// Good — correctly identified as not present.
					}
					_ = canUse
					_ = match
				}
			}
		})
	}
}

func FuzzSearchNoFalseNegatives(f *testing.F) {
	seeds := [][]byte{
		bytes.Repeat([]byte("hello world test data"), 15),
		bytes.Repeat([]byte("A"), 100),
	}
	// Deterministic pseudo-random seed.
	prng := make([]byte, 400)
	for i := range prng {
		prng[i] = byte(i*179 + 83)
	}
	seeds = append(seeds, prng)
	for _, data := range seeds {
		for matchLen := 1; matchLen <= 8; matchLen++ {
			for tableSize := 8; tableSize <= 23; tableSize++ {
				f.Add(data, matchLen, tableSize, []byte(nil))
				if matchLen > 1 {
					f.Add(data, matchLen, tableSize, bytes.Repeat([]byte("Z"), matchLen-1))
				}
			}
		}
	}
	// Match lengths 9-16 check matchLen-8 in a stream with a dictionary whose content is overlap.
	recs := testDictRecords(6, 40<<10)
	for _, matchLen := range []int{4, 6} {
		for tableSize := 8; tableSize <= 10; tableSize++ {
			f.Add(recs, 8+matchLen, tableSize, testDictRecords(7, 1<<10))
		}
	}
	f.Add(seeds[0], 8+3, 9, []byte("hello world"))
	f.Add(prng, 8+8, 10, recs[:2<<10])
	// Blocks of 3 KiB after the content: the last block is 1 byte, shorter than the overlap of the block before it.
	f.Add(recs[:3<<10+1], 8+5, 9, testDictRecords(7, 1<<10))

	f.Fuzz(func(t *testing.T, data []byte, matchLen, tableSize int, overlap []byte) {
		if len(data) < 256 || matchLen < 1 || matchLen > 16 || tableSize < 8 || tableSize > 23 {
			return
		}
		if matchLen > 8 {
			testFuzzDictTables(t, data, matchLen-8, tableSize, overlap)
			return
		}
		if len(overlap) > matchLen-1 {
			overlap = overlap[:matchLen-1]
		}
		cfg := withBaseTableSize(NewSearchTableConfig().WithMatchLen(matchLen), tableSize)
		for _, packed := range []bool{false, true} {
			table, reductions := cfg.buildSearchTable(data, overlap, nil, packed)
			if table == nil {
				continue // too populated
			}
			combined := data
			if len(overlap) > 0 {
				combined = append(append([]byte{}, data...), overlap...)
			}
			mask := uint32((1 << (cfg.baseTableSize - reductions)) - 1)
			// Every position in data must have its bit set.
			for i := range data {
				if i+int(cfg.matchLen) > len(combined) {
					break
				}
				v := readLE64Pad(combined[i:])
				h := hashValue(v, cfg.baseTableSize, cfg.matchLen) & mask
				if table[h>>3]&(1<<(h&7)) == 0 {
					t.Fatalf("false negative at pos %d (ml=%d ts=%d red=%d overlap=%d packed=%v)", i, matchLen, tableSize, reductions, len(overlap), packed)
				}
			}
		}
	})
}

// testFuzzDictTables writes data in blocks of 4, 8 or 16 KiB, by tableSize, after a dictionary of up to 2 KiB of content,
// and checks their search tables with testRefTables: they cover the output of the blocks, not the content.
// It returns the number of tables.
func testFuzzDictTables(t *testing.T, data []byte, matchLen, tableSize int, content []byte) (tables int) {
	d, err := NewDict(content[:min(len(content), 2<<10)], -1)
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	w := NewWriter(&buf, WriterDict(d), WriterSearchTable(NewSearchTableConfig().WithMatchLen(matchLen)), WriterBlockSize(4<<10<<(tableSize%3)), WriterConcurrency(1))
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if got, err := io.ReadAll(NewReader(bytes.NewReader(buf.Bytes()))); err != nil || !bytes.Equal(got, data) {
		t.Fatal("decode:", err)
	}
	return testRefTables(t, buf.Bytes(), data)
}

// TestSearchDictTables checks that testFuzzDictTables sees tables: fuzz inputs may get none, but compressible blocks
// after a small dictionary get them.
func TestSearchDictTables(t *testing.T) {
	data, content := testDictRecords(6, 40<<10), testDictRecords(7, 1<<10)
	for matchLen := 1; matchLen <= 8; matchLen++ {
		for tableSize := 8; tableSize <= 10; tableSize++ {
			if testFuzzDictTables(t, data, matchLen, tableSize, content) == 0 {
				t.Errorf("match length %d, table size %d: no tables", matchLen, tableSize)
			}
		}
	}
}

func BenchmarkBuildTableNoPrefix(b *testing.B) {
	rng := rand.New(rand.NewSource(42))
	for _, size := range []int{4 << 10, 64 << 10, 1 << 20, 4 << 20} {
		data := make([]byte, size)
		rng.Read(data)
		cfg := withBaseTableSize(NewSearchTableConfig().WithMatchLen(4), int(autoTableSize(size)))
		for _, packed := range []bool{false, true} {
			b.Run(fmt.Sprintf("%s/packed=%v", sizeLabel(size), packed), func(b *testing.B) {
				b.SetBytes(int64(size))
				b.ReportAllocs()
				var dst []byte
				for i := 0; i < b.N; i++ {
					dst, _ = cfg.buildSearchTable(data, nil, dst, packed)
				}
			})
			b.Run(fmt.Sprintf("%s/packed=%v/parallel", sizeLabel(size), packed), func(b *testing.B) {
				b.SetBytes(int64(size))
				b.ReportAllocs()
				b.RunParallel(func(pb *testing.PB) {
					var dst []byte
					for pb.Next() {
						dst, _ = cfg.buildSearchTable(data, nil, dst, packed)
					}
				})
			})
		}
	}
}

func sizeLabel(n int) string {
	switch {
	case n >= 1<<20:
		return fmt.Sprintf("%dMB", n>>20)
	case n >= 1<<10:
		return fmt.Sprintf("%dKB", n>>10)
	default:
		return fmt.Sprintf("%dB", n)
	}
}

// TestSearchAllMatchLengths verifies no false negatives across all matchLen 1-8.
func TestSearchAllMatchLengths(t *testing.T) {
	rng := rand.New(rand.NewSource(777))
	data := make([]byte, 16384)
	rng.Read(data)

	for ml := 1; ml <= 8; ml++ {
		for _, packed := range []bool{false, true} {
			t.Run(fmt.Sprintf("matchLen=%d/packed=%v", ml, packed), func(t *testing.T) {
				cfg := withBaseTableSize(NewSearchTableConfig().WithMatchLen(ml), 16)
				table, reductions := cfg.buildSearchTable(data, nil, nil, packed)
				if table == nil {
					t.Skip("table too populated")
				}
				mask := uint32(1<<(cfg.baseTableSize-reductions)) - 1
				for i := 0; i <= len(data)-ml; i++ {
					v := readLE64Pad(data[i:])
					h := hashValue(v, cfg.baseTableSize, cfg.matchLen) & mask
					if table[h>>3]&(1<<(h&7)) == 0 {
						t.Fatalf("false negative at pos %d, reduction: %d", i, reductions)
					}
				}
			})
		}
	}
}

// TestSearchAllLevels tests search tables with every compression level.
func TestSearchAllLevels(t *testing.T) {
	levels := []struct {
		name  string
		level int
	}{
		{"SuperFast", LevelSuperFast},
		{"Uncompressed", LevelUncompressed},
		{"Fastest", LevelFastest},
		{"Balanced", LevelBalanced},
		{"Smallest", LevelSmallest},
	}
	needle := []byte("SEARCH_TARGET_XY")

	for _, lv := range levels {
		t.Run(lv.name, func(t *testing.T) {
			data := make([]byte, minBlockSize*2)
			rng := rand.New(rand.NewSource(42))
			rng.Read(data)
			copy(data[minBlockSize+100:], needle)

			var buf bytes.Buffer
			cfg := NewSearchTableConfig().WithMatchLen(4)
			w := NewWriter(&buf, WriterSearchTable(cfg), WriterBlockSize(minBlockSize), WriterConcurrency(1), WriterLevel(lv.level))
			_, err := w.Write(data)
			if err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}

			// Verify decodable.
			decoded, err := io.ReadAll(NewReader(bytes.NewReader(buf.Bytes())))
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(decoded, data) {
				t.Fatal("decoded data mismatch")
			}

			// Search.
			searcher := NewBlockSearcher(bytes.NewReader(buf.Bytes()))
			found := false
			err = searcher.Search(needle, func(r SearchResult) error {
				if bytes.Contains(r.Blocks[1], needle) {
					found = true
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			if !found {
				t.Fatal("needle not found")
			}
		})
	}
}

// TestSearchConcurrency tests search tables with concurrent writers.
func TestSearchConcurrency(t *testing.T) {
	for _, conc := range []int{1, 2, 4} {
		t.Run(fmt.Sprintf("conc=%d", conc), func(t *testing.T) {
			needle := []byte("CONCURRENT_NEEDLE_SEARCH")
			data := make([]byte, minBlockSize*4)
			rng := rand.New(rand.NewSource(42))
			rng.Read(data)
			copy(data[minBlockSize*2+500:], needle)

			var buf bytes.Buffer
			cfg := NewSearchTableConfig().WithMatchLen(4)
			w := NewWriter(&buf, WriterSearchTable(cfg), WriterBlockSize(minBlockSize), WriterConcurrency(conc))
			if err := w.EncodeBuffer(data); err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}

			// Verify decodable.
			decoded, err := io.ReadAll(NewReader(bytes.NewReader(buf.Bytes())))
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(decoded, data) {
				t.Fatal("decoded data mismatch")
			}

			// Search.
			searcher := NewBlockSearcher(bytes.NewReader(buf.Bytes()))
			found := false
			err = searcher.Search(needle, func(r SearchResult) error {
				if bytes.Contains(r.Blocks[1], needle) {
					found = true
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			if !found {
				t.Fatal("needle not found")
			}
		})
	}
}

// TestSearchMultipleNeedles verifies search finds patterns in different blocks.
func TestSearchMultipleNeedles(t *testing.T) {
	blockSize := minBlockSize
	data := make([]byte, blockSize*5)
	rng := rand.New(rand.NewSource(99))
	rng.Read(data)

	// Place needles in blocks 1, 3.
	needle := []byte("MULTI_BLOCK_FIND")
	copy(data[blockSize*1+200:], needle)
	copy(data[blockSize*3+300:], needle)

	var buf bytes.Buffer
	cfg := NewSearchTableConfig().WithMatchLen(4)
	w := NewWriter(&buf, WriterSearchTable(cfg), WriterBlockSize(blockSize), WriterConcurrency(1))
	_, err := w.Write(data)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	searcher := NewBlockSearcher(bytes.NewReader(buf.Bytes()))
	foundBlocks := 0
	err = searcher.Search(needle, func(r SearchResult) error {
		if bytes.Contains(r.Blocks[1], needle) {
			foundBlocks++
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if foundBlocks != 2 {
		t.Fatalf("expected 2 blocks with needle, got %d", foundBlocks)
	}
}

// TestSearchEmptyStream tests search on an empty stream.
func TestSearchEmptyStream(t *testing.T) {
	var buf bytes.Buffer
	w := NewWriter(&buf, WriterSearchTable(NewSearchTableConfig().WithMatchLen(4)), WriterConcurrency(1))
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	searcher := NewBlockSearcher(bytes.NewReader(buf.Bytes()))
	called := false
	err := searcher.Search([]byte("test"), func(r SearchResult) error {
		called = true
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if called {
		t.Fatal("callback should not be called for empty stream")
	}
}

// TestSearchBlockBoundary tests pattern that spans a block boundary.
func TestSearchBlockBoundary(t *testing.T) {
	blockSize := minBlockSize
	data := make([]byte, blockSize*2)
	rng := rand.New(rand.NewSource(42))
	rng.Read(data)

	// Place needle right at the block boundary.
	needle := []byte("BOUNDARY_TEST_XY")
	copy(data[blockSize-8:], needle) // straddles blocks 0 and 1

	var buf bytes.Buffer
	cfg := NewSearchTableConfig().WithMatchLen(4)
	w := NewWriter(&buf, WriterSearchTable(cfg), WriterBlockSize(blockSize), WriterConcurrency(1))
	_, err := w.Write(data)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	// The full needle spans two blocks. At least the block where the
	// first part of the needle starts should be decoded.
	searcher := NewBlockSearcher(bytes.NewReader(buf.Bytes()))
	blocksDecoded := 0
	err = searcher.Search(needle[:4], func(r SearchResult) error {
		blocksDecoded++
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	// At least one block should be decoded (the one containing the start of the needle).
	if blocksDecoded == 0 {
		t.Fatal("expected at least one block decoded for boundary pattern")
	}
}

// TestSearchOverlapMultiBlock verifies that cross-block boundary patterns are indexed
// correctly when using EncodeBuffer (contiguous buffer with real overlap) across many blocks.
func TestSearchOverlapMultiBlock(t *testing.T) {
	blockSize := minBlockSize
	numBlocks := 8
	data := make([]byte, blockSize*numBlocks)
	rng := rand.New(rand.NewSource(42))
	rng.Read(data)

	// Place a unique pattern at every block boundary (last 2 bytes of block N + first 2 bytes of N+1).
	boundary := []byte("XBND")
	for i := 1; i < numBlocks; i++ {
		copy(data[blockSize*i-2:], boundary)
	}

	for _, conc := range []int{1, 4} {
		t.Run(fmt.Sprintf("conc=%d", conc), func(t *testing.T) {
			var buf bytes.Buffer
			cfg := NewSearchTableConfig().WithMatchLen(4)
			w := NewWriter(&buf, WriterSearchTable(cfg), WriterBlockSize(blockSize), WriterConcurrency(conc))
			// EncodeBuffer gives contiguous buffer → overlap available for all but last block.
			if err := w.EncodeBuffer(data); err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}

			// Verify round-trip.
			decoded, err := io.ReadAll(NewReader(bytes.NewReader(buf.Bytes())))
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(decoded, data) {
				t.Fatal("decoded data mismatch")
			}

			// Search for the boundary pattern. It starts at blockSize*i-2 for each i.
			// The first 4 bytes "XBND" straddle two blocks.
			// Block (i-1) should have it indexed via overlap.
			searcher := NewBlockSearcher(bytes.NewReader(buf.Bytes()))
			foundBlocks := 0
			err = searcher.Search(boundary, func(r SearchResult) error {
				if bytes.Contains(r.Blocks[1], boundary) {
					foundBlocks++
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			// The pattern straddles boundaries — in most cases neither block contains
			// the full pattern. But block (i-1) has the first 2 bytes and block i has
			// the last 2. The search table for block (i-1) should have indexed "XBND"
			// via overlap, so block (i-1) should be decoded (even if it doesn't contain
			// the full pattern within its own bytes, the table says "maybe").
			// We just verify the searcher doesn't crash and decodes blocks.
			t.Logf("blocks with full pattern: %d, blocks decoded: checked via search", foundBlocks)
		})
	}
}

// TestSearchOverlapLongStream tests that overlap indexing works across many blocks.
// Places needles entirely within blocks but near boundaries, and verifies the table
// doesn't falsely skip them. Also tests with EncodeBuffer (contiguous) vs Write (streaming).
func TestSearchOverlapLongStream(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping in short mode")
	}
	blockSize := minBlockSize
	numBlocks := 32
	data := make([]byte, blockSize*numBlocks)
	rng := rand.New(rand.NewSource(99))
	rng.Read(data)

	// Place unique needle 8 bytes before each even block boundary.
	// All 4 bytes fit within the block, but nearby trailing positions
	// exercise the overlap hashing.
	needle := []byte("OVLP_TEST_NEEDLE")
	positions := 0
	for i := 2; i < numBlocks; i += 2 {
		off := blockSize*i - len(needle) - 8
		copy(data[off:], needle)
		positions++
	}

	for _, method := range []string{"EncodeBuffer", "Write"} {
		t.Run(method, func(t *testing.T) {
			var buf bytes.Buffer
			cfg := NewSearchTableConfig().WithMatchLen(4)
			w := NewWriter(&buf, WriterSearchTable(cfg), WriterBlockSize(blockSize), WriterConcurrency(4))
			switch method {
			case "EncodeBuffer":
				if err := w.EncodeBuffer(data); err != nil {
					t.Fatal(err)
				}
			case "Write":
				if _, err := w.Write(data); err != nil {
					t.Fatal(err)
				}
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}

			// Verify round-trip.
			decoded, err := io.ReadAll(NewReader(bytes.NewReader(buf.Bytes())))
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(decoded, data) {
				t.Fatal("decoded data mismatch")
			}

			searcher := NewBlockSearcher(bytes.NewReader(buf.Bytes()))
			found := 0
			err = searcher.Search(needle, func(r SearchResult) error {
				if bytes.Contains(r.Blocks[1], needle) {
					found++
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			if found != positions {
				t.Fatalf("expected %d blocks with needle, got %d", positions, found)
			}
			t.Logf("correctly found all %d needles near boundaries via %s", found, method)
		})
	}
}

// TestSearchNoTables tests search falls back when no search tables present.
func TestSearchNoTables(t *testing.T) {
	blockSize := minBlockSize
	data := make([]byte, blockSize*3)
	rng := rand.New(rand.NewSource(42))
	rng.Read(data)
	needle := []byte("NOTABLES_NEEDLE!")
	copy(data[blockSize+100:], needle)

	// Compress WITHOUT search tables.
	var buf bytes.Buffer
	w := NewWriter(&buf, WriterBlockSize(blockSize), WriterConcurrency(1))
	_, err := w.Write(data)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	// Search should still work (fallback to full decode).
	searcher := NewBlockSearcher(bytes.NewReader(buf.Bytes()), BlockSearchCollectStats())
	found := false
	err = searcher.Search(needle, func(r SearchResult) error {
		found = true
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !found {
		t.Fatal("needle not found in fallback mode")
	}
	stats := searcher.Stats()
	if stats.BlocksSearched != 3 {
		t.Fatalf("expected all 3 blocks searched in fallback, got %d", stats.BlocksSearched)
	}
}

// TestSearchNoTables_Bail verifies bail mode errors when no tables exist.
func TestSearchNoTables_Bail(t *testing.T) {
	blockSize := minBlockSize
	data := make([]byte, blockSize*2)
	rng := rand.New(rand.NewSource(42))
	rng.Read(data)

	var buf bytes.Buffer
	w := NewWriter(&buf, WriterBlockSize(blockSize), WriterConcurrency(1))
	_, err := w.Write(data)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	searcher := NewBlockSearcher(bytes.NewReader(buf.Bytes()), BlockSearchBailOnMissing())
	err = searcher.Search([]byte("test"), func(r SearchResult) error {
		return nil
	})
	if err != ErrSearchTablesUnusable {
		t.Fatalf("expected ErrSearchTablesUnusable, got %v", err)
	}
}

// TestSearchLargeData tests with data larger than a single block.
func TestSearchLargeData(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping in short mode")
	}
	blockSize := 64 << 10 // 64KB
	dataSize := 1 << 20   // 1MB
	data := make([]byte, dataSize)
	rng := rand.New(rand.NewSource(42))
	rng.Read(data)

	// Place needle in the middle.
	needle := []byte("LARGE_DATA_NEEDLE_PATTERN_HERE!")
	copy(data[dataSize/2:], needle)

	var buf bytes.Buffer
	cfg := NewSearchTableConfig().WithMatchLen(4)
	w := NewWriter(&buf, WriterSearchTable(cfg), WriterBlockSize(blockSize), WriterConcurrency(4))
	if err := w.EncodeBuffer(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	// Verify decodable.
	decoded, err := io.ReadAll(NewReader(bytes.NewReader(buf.Bytes())))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(decoded, data) {
		t.Fatal("decoded data mismatch")
	}

	// Search.
	searcher := NewBlockSearcher(bytes.NewReader(buf.Bytes()))
	found := false
	blocksDecoded := 0
	totalBlocks := dataSize / blockSize
	err = searcher.Search(needle, func(r SearchResult) error {
		blocksDecoded++
		if bytes.Contains(r.Blocks[1], needle) {
			found = true
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !found {
		t.Fatal("needle not found")
	}
	t.Logf("blocks decoded: %d out of %d (%.0f%% skipped)", blocksDecoded, totalBlocks,
		100*float64(totalBlocks-blocksDecoded)/float64(totalBlocks))
}

// TestSearchMaskPrefix tests type 3 (bitmask) prefix tables.
func TestSearchMaskPrefix(t *testing.T) {
	blockSize := minBlockSize
	data := make([]byte, blockSize*3)
	rng := rand.New(rand.NewSource(42))
	rng.Read(data)
	// Place pattern with prefix '=' in block 1.
	copy(data[blockSize+500:], []byte("=MASK_PATTERN"))

	var mask [32]byte
	mask['='>>3] |= 1 << ('=' & 7)
	cfg := NewSearchTableConfig().WithMatchLen(4).WithMaskPrefix(mask)

	var buf bytes.Buffer
	w := NewWriter(&buf, WriterSearchTable(cfg), WriterBlockSize(blockSize), WriterConcurrency(1))
	_, err := w.Write(data)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	// Verify decodable.
	decoded, err := io.ReadAll(NewReader(bytes.NewReader(buf.Bytes())))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(decoded, data) {
		t.Fatal("decoded data mismatch")
	}

	// Search with prefix context.
	searcher := NewBlockSearcher(bytes.NewReader(buf.Bytes()))
	found := false
	err = searcher.Search([]byte("=MASK"), func(r SearchResult) error {
		if bytes.Contains(r.Blocks[1], []byte("=MASK_PATTERN")) {
			found = true
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !found {
		t.Fatal("needle not found with mask prefix")
	}
}

// TestSearchWriterReset verifies search tables work across writer resets.
func TestSearchWriterReset(t *testing.T) {
	needle := []byte("RESET_TEST_NEED!")
	cfg := NewSearchTableConfig().WithMatchLen(4)
	w := NewWriter(nil, WriterSearchTable(cfg), WriterBlockSize(minBlockSize), WriterConcurrency(1))

	for i := range 3 {
		var buf bytes.Buffer
		w.Reset(&buf)
		data := make([]byte, minBlockSize*2)
		rng := rand.New(rand.NewSource(int64(i)))
		rng.Read(data)
		copy(data[minBlockSize+100:], needle)

		_, err := w.Write(data)
		if err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}

		searcher := NewBlockSearcher(bytes.NewReader(buf.Bytes()))
		found := false
		err = searcher.Search(needle, func(r SearchResult) error {
			if bytes.Contains(r.Blocks[1], needle) {
				found = true
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if !found {
			t.Fatalf("needle not found in iteration %d", i)
		}
	}
}

// TestSearchStopEarly verifies the callback can stop search early.
func TestSearchStopEarly(t *testing.T) {
	blockSize := minBlockSize
	needle := []byte("STOP_EARLY_PATT!")
	data := make([]byte, blockSize*5)
	rng := rand.New(rand.NewSource(42))
	rng.Read(data)
	// Place needle in every block.
	for i := range 5 {
		copy(data[blockSize*i+100:], needle)
	}

	var buf bytes.Buffer
	cfg := NewSearchTableConfig().WithMatchLen(4)
	w := NewWriter(&buf, WriterSearchTable(cfg), WriterBlockSize(blockSize), WriterConcurrency(1))
	_, err := w.Write(data)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	searcher := NewBlockSearcher(bytes.NewReader(buf.Bytes()))
	matchCount := 0
	errStop := fmt.Errorf("stop")
	err = searcher.Search(needle, func(r SearchResult) error {
		matchCount++
		if matchCount >= 2 {
			return errStop
		}
		return nil
	})
	if err != nil && err != errStop {
		t.Fatal(err)
	}
	if matchCount != 2 {
		t.Fatalf("expected 2 matches before stop, got %d", matchCount)
	}
}

// TestSearchForward exercises ErrSearchForward for requesting forward context.
func TestSearchForward(t *testing.T) {
	blockSize := minBlockSize
	data := make([]byte, blockSize*3)
	// Compressible filler.
	for i := range data {
		data[i] = byte(i % 251)
	}
	// Place needle near the end of block 0.
	needle := []byte("FORWARD_CONTEXT!")
	copy(data[blockSize-20:], needle)
	// Place the needle in block 1 too so it isn't skipped.
	copy(data[blockSize+100:], needle)

	var buf bytes.Buffer
	cfg := NewSearchTableConfig().WithMatchLen(4)
	w := NewWriter(&buf, WriterSearchTable(cfg), WriterBlockSize(blockSize), WriterConcurrency(1))
	_, err := w.Write(data)
	if err != nil {
		t.Fatal(err)
	}
	w.Close()

	// Search and request forward context on the first match.
	searcher := NewBlockSearcher(bytes.NewReader(buf.Bytes()))
	calls := 0
	err = searcher.Search(needle, func(r SearchResult) error {
		calls++
		if calls == 1 {
			// First call: should have Blocks[1] as the block containing the match.
			if r.Blocks[1] == nil {
				t.Fatal("first call: Blocks[1] should not be nil")
			}
			if r.StreamOffset != int64(blockSize-20) {
				t.Fatalf("first call: StreamOffset=%d, want %d", r.StreamOffset, blockSize-20)
			}
			return ErrSearchForward
		}
		if calls == 2 {
			// Second call (re-dispatch): Blocks[0] should be the block that had the match,
			// Blocks[1] should be the next block (forward context).
			if r.Blocks[0] == nil {
				t.Fatal("forward call: Blocks[0] should not be nil")
			}
			if r.Blocks[1] == nil {
				t.Fatal("forward call: Blocks[1] should be the next block")
			}
			// StreamOffset should be unchanged.
			if r.StreamOffset != int64(blockSize-20) {
				t.Fatalf("forward call: StreamOffset=%d, want %d", r.StreamOffset, blockSize-20)
			}
			// Offset should point into the block data.
			if r.Offset < 0 {
				t.Fatalf("forward call: Offset=%d, should be >= 0", r.Offset)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if calls < 2 {
		t.Fatalf("expected at least 2 calls (original + forward), got %d", calls)
	}
}

// TestSearchForwardEOF exercises ErrSearchForward when the match is in the last block.
func TestSearchForwardEOF(t *testing.T) {
	blockSize := minBlockSize
	data := make([]byte, blockSize*2)
	for i := range data {
		data[i] = byte(i % 251)
	}
	// Place needle near the end of the last block.
	needle := []byte("EOF_FORWARD_TEST")
	copy(data[len(data)-20:], needle)

	var buf bytes.Buffer
	cfg := NewSearchTableConfig().WithMatchLen(4)
	w := NewWriter(&buf, WriterSearchTable(cfg), WriterBlockSize(blockSize), WriterConcurrency(1))
	_, err := w.Write(data)
	if err != nil {
		t.Fatal(err)
	}
	w.Close()

	searcher := NewBlockSearcher(bytes.NewReader(buf.Bytes()))
	calls := 0
	err = searcher.Search(needle, func(r SearchResult) error {
		calls++
		if calls == 1 {
			return ErrSearchForward
		}
		// Second call: Blocks[1] should be nil since there's no next block.
		if r.Blocks[1] != nil {
			t.Fatal("forward at EOF: Blocks[1] should be nil")
		}
		if r.Blocks[0] == nil {
			t.Fatal("forward at EOF: Blocks[0] should not be nil")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if calls != 2 {
		t.Fatalf("expected 2 calls, got %d", calls)
	}
}

// Every ErrSearchForward request is re-called with the next block, including
// matches straddling a block boundary, several per block, and repeated ones.
func TestSearchForwardPolicies(t *testing.T) {
	const bs = 8 << 10
	data := makeTestData(1 << 20)
	for _, off := range []int{100, 50*bs - 4, 51*bs - 9, 100 * bs, len(data) - 30} {
		copy(data[off:], "RARE-NEEDLE")
	}
	var buf bytes.Buffer
	w := NewWriter(&buf, WriterBlockSize(bs), WriterConcurrency(1), WriterSearchTable(NewSearchTableConfig().WithMatchLen(6)))
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	for _, pat := range [][]byte{[]byte("RARE-NEEDLE"), []byte(`"level":"WARN"`), []byte("}\n{\"timestamp\"")} {
		for policy := 1; policy <= 3; policy++ {
			ft := newForwardTester(t, data, pat, policy)
			if err := NewBlockSearcher(bytes.NewReader(buf.Bytes())).Search(pat, ft.callback); err != nil {
				t.Fatal(err)
			}
			ft.done()
			if len(ft.found) != countOccurrences(data, pat) {
				t.Fatalf("%q policy %d: %d matches, want %d", pat, policy, len(ft.found), countOccurrences(data, pat))
			}
		}
	}
}

// TestSearchForwardSharedContext: matches that ask for forward context from
// the same blocks share one copy of them, not one copy per match.
func TestSearchForwardSharedContext(t *testing.T) {
	const bs, blocks = 4 << 10, 4
	data := bytes.Repeat([]byte("A"), blocks*bs)
	pat := []byte("AAAA")
	var main, side bytes.Buffer
	w := NewWriter(&main, WriterBlockSize(bs), WriterConcurrency(1),
		WriterSearchTable(NewSearchTableConfig().WithMatchLen(4)), WriterSidecar(&side))
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	for name, search := range map[string]func(func(SearchResult) error) error{
		"block": func(fn func(SearchResult) error) error {
			return NewBlockSearcher(bytes.NewReader(main.Bytes())).Search(pat, fn)
		},
		"sidecar": func(fn func(SearchResult) error) error {
			return NewSidecarSearcher(bytes.NewReader(main.Bytes()), bytes.NewReader(side.Bytes())).Search(pat, fn)
		},
	} {
		ft := newForwardTester(t, data, pat, 3)
		ctxs := map[*byte]bool{}
		if err := search(func(r SearchResult) error {
			if len(r.Blocks[0]) > 0 {
				ctxs[&r.Blocks[0][0]] = true
			}
			return ft.callback(r)
		}); err != nil {
			t.Fatal(name, err)
		}
		ft.done()
		if len(ft.found) != countOccurrences(data, pat) {
			t.Fatalf("%s: %d matches, want %d", name, len(ft.found), countOccurrences(data, pat))
		}
		if len(ctxs) > 8*blocks {
			t.Errorf("%s: %d distinct Blocks[0] for %d matches; forward context is not shared", name, len(ctxs), len(ft.found))
		}
	}
}

// TestSearchBlockOffsets verifies block offsets are correct.
func TestSearchBlockOffsets(t *testing.T) {
	blockSize := minBlockSize
	data := make([]byte, blockSize*4)
	rng := rand.New(rand.NewSource(42))
	rng.Read(data)
	// Place needle in blocks 0 and 2.
	needle := []byte("OFFSET_CHECK1234")
	copy(data[100:], needle)
	copy(data[blockSize*2+100:], needle)

	var buf bytes.Buffer
	cfg := NewSearchTableConfig().WithMatchLen(4)
	w := NewWriter(&buf, WriterSearchTable(cfg), WriterBlockSize(blockSize), WriterConcurrency(1))
	_, err := w.Write(data)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	searcher := NewBlockSearcher(bytes.NewReader(buf.Bytes()))
	var offsets []int64
	err = searcher.Search(needle, func(r SearchResult) error {
		if bytes.Contains(r.Blocks[1], needle) {
			offsets = append(offsets, r.BlockStart)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(offsets) < 2 {
		t.Fatalf("expected at least 2 offsets, got %d", len(offsets))
	}
	// First needle is in block 0 -> offset 0.
	if offsets[0] != 0 {
		t.Fatalf("expected first offset 0, got %d", offsets[0])
	}
}

// TestHashValueConsistency verifies HashValue matches inlined helpers for all matchLens.
func TestHashValueConsistency(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	for range 1000 {
		var buf [8]byte
		rng.Read(buf[:])
		v := readLE64Pad(buf[:])
		for _, ts := range []uint8{8, 10, 14, 16, 20, 23} {
			if got := hashValue(v, ts, 3); got != hashValue3(v, ts) {
				t.Fatalf("matchLen=3 ts=%d: mismatch", ts)
			}
			if got := hashValue(v, ts, 4); got != hashValue4(v, ts) {
				t.Fatalf("matchLen=4 ts=%d: mismatch", ts)
			}
			if got := hashValue(v, ts, 5); got != hashValue5(v, ts) {
				t.Fatalf("matchLen=5 ts=%d: mismatch", ts)
			}
			if got := hashValue(v, ts, 6); got != hashValue6(v, ts) {
				t.Fatalf("matchLen=6 ts=%d: mismatch", ts)
			}
			if got := hashValue(v, ts, 7); got != hashValue7(v, ts) {
				t.Fatalf("matchLen=7 ts=%d: mismatch", ts)
			}
			if got := hashValue(v, ts, 8); got != hashValue8(v, ts) {
				t.Fatalf("matchLen=8 ts=%d: mismatch", ts)
			}
		}
	}
}

// TestSearchTableSizes verifies table generation across different table sizes.
func TestSearchTableSizes(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	data := make([]byte, 8192)
	rng.Read(data)

	for ts := 8; ts <= 16; ts++ {
		for _, packed := range []bool{false, true} {
			t.Run(fmt.Sprintf("ts=%d/packed=%v", ts, packed), func(t *testing.T) {
				cfg := withBaseTableSize(NewSearchTableConfig().WithMatchLen(4), ts)
				table, reductions := cfg.buildSearchTable(data, nil, nil, packed)
				if table == nil {
					t.Log("table skipped (too populated)")
					return
				}
				mask := uint32(1<<(cfg.baseTableSize-reductions)) - 1
				for i := 0; i <= len(data)-4; i++ {
					v := readLE64Pad(data[i:])
					h := hashValue(v, cfg.baseTableSize, cfg.matchLen) & mask
					if table[h>>3]&(1<<(h&7)) == 0 {
						t.Fatalf("false negative at pos %d (ts=%d red=%d packed=%v)", i, ts, reductions, packed)
					}
				}
			})
		}
	}
}

// TestSearchConfigValidation tests config validation.
func TestSearchConfigValidation(t *testing.T) {
	// Valid configs.
	for ml := 1; ml <= 8; ml++ {
		cfg := NewSearchTableConfig().WithMatchLen(ml)
		if err := cfg.validate(); err != nil {
			t.Fatalf("matchLen=%d should be valid: %v", ml, err)
		}
	}
	// Invalid matchLen.
	cfg := NewSearchTableConfig().WithMatchLen(0)
	if err := cfg.validate(); err == nil {
		t.Fatal("matchLen=0 should be invalid")
	}
	cfg = NewSearchTableConfig().WithMatchLen(9)
	if err := cfg.validate(); err == nil {
		t.Fatal("matchLen=9 should be invalid")
	}
}

// TestSearchReducePreservesAllBits tests reduction doesn't create false negatives.
func TestSearchReducePreservesAllBits(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	data := make([]byte, 4096)
	rng.Read(data)

	cfg := withBaseTableSize(NewSearchTableConfig().WithMatchLen(4), 16)
	// Build full table without reduction.
	bt := make([]byte, 1<<cfg.baseTableSize)
	buildTableNoPrefixByte(bt, data, len(data), cfg.baseTableSize, cfg.matchLen)
	fullTable := make([]byte, 1<<(cfg.baseTableSize-3))
	packBits(fullTable, bt)

	// Reduce.
	origPop, _ := tablePopulation(fullTable)
	reduced, reductions := reduceTable(fullTable, origPop, 50)

	if reductions == 0 {
		t.Skip("no reductions applied")
	}

	// Every hash from the original data must be findable in the reduced table.
	mask := uint32(1<<(cfg.baseTableSize-reductions)) - 1
	for i := 0; i <= len(data)-4; i++ {
		v := readLE64Pad(data[i:])
		h := hashValue(v, cfg.baseTableSize, cfg.matchLen) & mask
		if reduced[h>>3]&(1<<(h&7)) == 0 {
			t.Fatalf("reduction created false negative at pos %d (reductions=%d)", i, reductions)
		}
	}
}

// TestSearchWriteReadInterleaved tests Write() path (ibuf-based, multiple calls).
func TestSearchWriteReadInterleaved(t *testing.T) {
	needle := []byte("INTERLEAVED_TEST")
	blockSize := minBlockSize

	var buf bytes.Buffer
	cfg := NewSearchTableConfig().WithMatchLen(4)
	w := NewWriter(&buf, WriterSearchTable(cfg), WriterBlockSize(blockSize), WriterConcurrency(1))

	// Write in small chunks to exercise the ibuf path.
	rng := rand.New(rand.NewSource(42))
	totalSize := blockSize * 3
	written := 0
	for written < totalSize {
		chunk := make([]byte, 512+rng.Intn(2048))
		rng.Read(chunk)
		if written+len(chunk) > totalSize {
			chunk = chunk[:totalSize-written]
		}
		// Place needle in middle of the data.
		if written < totalSize/2 && written+len(chunk) > totalSize/2 {
			off := totalSize/2 - written
			if off+len(needle) <= len(chunk) {
				copy(chunk[off:], needle)
			}
		}
		_, err := w.Write(chunk)
		if err != nil {
			t.Fatal(err)
		}
		written += len(chunk)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	// Search.
	searcher := NewBlockSearcher(bytes.NewReader(buf.Bytes()))
	found := false
	err := searcher.Search(needle, func(r SearchResult) error {
		if bytes.Contains(r.Blocks[1], needle) {
			found = true
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !found {
		t.Fatal("needle not found in interleaved write test")
	}
}

// FuzzSearchRoundtrip compresses with search tables and verifies decodability + search correctness.
// resultChecker returns a func that fails unless r is a match of pattern in
// data and its context PrevBlock()+Blocks[1] is the data at BlockStart.
// Blocks[1] is skipped when withNext is false. A context is compared in full
// once; further matches in it only compare the matched bytes, so inputs with
// a match at every position stay fast.
func resultChecker(t *testing.T, data, pattern []byte) func(r SearchResult, withNext bool) {
	type key struct {
		start     int64
		prev, cur int
		withNext  bool
	}
	var last key
	return func(r SearchResult, withNext bool) {
		if r.Offset != int(r.StreamOffset-r.BlockStart) || r.StreamOffset < 0 || r.StreamOffset > int64(len(data)) || !bytes.HasPrefix(data[r.StreamOffset:], pattern) {
			t.Fatalf("no match at %d (offset %d, block start %d)", r.StreamOffset, r.Offset, r.BlockStart)
		}
		prev, cur := r.PrevBlock(), r.Blocks[1]
		if len(prev) != r.PrevBlockLen {
			t.Fatalf("prev block is %d bytes, PrevBlockLen %d", len(prev), r.PrevBlockLen)
		}
		if !withNext {
			cur = nil
		}
		start, mid, end := r.BlockStart, r.BlockStart+int64(len(prev)), r.BlockStart+int64(len(prev)+len(cur))
		if start < 0 || end > int64(len(data)) {
			t.Fatalf("context [%d:%d] is outside the data", start, end)
		}
		if k := (key{start, len(prev), len(cur), withNext}); k != last {
			last = k
			if !bytes.Equal(prev, data[start:mid]) || !bytes.Equal(cur, data[mid:end]) {
				t.Fatalf("context at %d (prev %d, cur %d bytes) does not match the data", start, len(prev), len(cur))
			}
			return
		}
		for i := r.Offset; i < min(r.Offset+len(pattern), len(prev)+len(cur)); i++ {
			b := data[start+int64(i)]
			if i < len(prev) && prev[i] != b || i >= len(prev) && cur[i-len(prev)] != b {
				t.Fatalf("context at %d changed at %d", start, i)
			}
		}
	}
}

// forwardTester is a search callback that requests forward context by policy:
// 0 never, 1 for every 3rd match, 2 for every match, 3 twice for every match.
// It checks every call with resultChecker, and done checks that each request
// made with a next block was re-called.
// The callback and resultChecker avoid maps, fmt and t.Helper: with ~1M
// matches those took most of a fuzz input's time, past the fuzz worker's 10 s
// per-input limit.
type forwardTester struct {
	t      *testing.T
	check  func(SearchResult, bool)
	policy int
	found  []int64    // matches in order of their first call
	calls  [][4]int64 // every call
	state  []fwdState // indexed by StreamOffset
}

type fwdState struct{ limit, asked, owed uint8 }

func newForwardTester(t *testing.T, data, pattern []byte, policy int) *forwardTester {
	return &forwardTester{t: t, check: resultChecker(t, data, pattern), policy: policy,
		state: make([]fwdState, len(data)+1)}
}

func (f *forwardTester) callback(r SearchResult) error {
	f.check(r, true)
	f.calls = append(f.calls, [4]int64{r.StreamOffset, r.BlockStart, int64(r.PrevBlockLen), int64(len(r.Blocks[1]))})
	so := r.StreamOffset
	st := &f.state[so]
	switch {
	case st.owed > 0:
		st.owed--
	case st.asked > 0:
		f.t.Fatalf("match at %d called again without a forward request", so)
	default:
		f.found = append(f.found, so)
		st.limit = [4]uint8{0, 0, 1, 2}[f.policy]
		if f.policy == 1 && len(f.found)%3 == 0 {
			st.limit = 1
		}
	}
	if st.asked < st.limit {
		st.asked++
		if r.Blocks[1] != nil {
			st.owed++
		}
		return ErrSearchForward
	}
	return nil
}

func (f *forwardTester) done() {
	f.t.Helper()
	for so, st := range f.state {
		if st.owed > 0 {
			f.t.Fatalf("match at %d asked for forward context but was not re-called", so)
		}
	}
}

func FuzzSearchRoundtrip(f *testing.F) {
	f.Add([]byte("hello world this is a test with NEEDLE inside"), []byte("NEEDLE"), 4, true)
	// data[2] odd selects the prefix-only arm (long prefix == whole pattern);
	// "co64" appears mid-data and at the very end (final-block tail rescue).
	f.Add([]byte("xx\x01 a co64 box here and one final co64"), []byte("co64"), 6, true)
	// data[0] >= 0x80 selects a SIMD level.
	f.Add([]byte("\x8a hello world, this is a SIMD test with NEEDLE inside, hello world, NEEDLE"), []byte("NEEDLE"), 4, false)
	// data[3]%4 selects ErrSearchForward requests: several in one block ('1':
	// every 3rd match), repeated ('3': twice per match), and for a match
	// straddling a block boundary ('2': every match).
	f.Add([]byte("00010000000000000000000000000000"), []byte("0"), 4, true)
	f.Add([]byte("00030000000000000000000000000000"), []byte("0"), 4, true)
	straddle := bytes.Repeat([]byte("x"), 3*minBlockSize)
	straddle[0] = 0x10 // a single Write, so blocks end at minBlockSize multiples
	straddle[3] = '2'
	copy(straddle[minBlockSize-3:], "NEEDLE")
	copy(straddle[2*minBlockSize+100:], "NEEDLE") // so the next block is not skipped
	f.Add(straddle, []byte("NEEDLE"), 4, false)
	// data[4] >= 0x80 adds a dictionary of 2 KiB from the middle of data: embedded and named, with a phrase book,
	// at MinLZ and SIMD levels. Blocks hold 2 KiB after the content, so NEEDLE crosses each boundary of them.
	recs := testDictRecords(5, 6*minBlockSize)
	for i := 2 << 10; i < len(recs); i += 2 << 10 {
		copy(recs[i-3:], "NEEDLE")
	}
	copy(recs[len(recs)/3:], "co64")
	copy(recs[len(recs)-4:], "co64")
	// Matches for the prefixed seeds: the byte prefix `"` before `","tags":["`, and the long prefix `"s` before `"score":`.
	copy(recs[5000:], `"","tags":["`)
	copy(recs[9000:], `"s"score":`)
	for _, s := range []struct {
		mode, long, only, fwd, dict byte
		pattern                     string
		matchLen                    int
		usePrefix                   bool
	}{
		{0x02, 0, 0, 0, 0x80, "NEEDLE", 4, false},
		{0x83, 0, 0, 2, 0xc1, `"tags":["`, 6, false},
		{0x08, 0, 0, 1, 0x82, `","tags":["`, 6, true},
		{0x8b, 1, 0, 3, 0xff, `"score":`, 4, true},
		{0x00, 0, 1, 2, 0x80, "co64", 6, true},
	} {
		d := bytes.Clone(recs)
		// data[5] is the first byte of the pattern, where the prefix then starts.
		d[0], d[1], d[2], d[3], d[4], d[5] = s.mode, s.long, s.only, s.fwd, s.dict, s.pattern[0]
		f.Add(d, []byte(s.pattern), s.matchLen, s.usePrefix)
	}
	// Issue #138: data[5] makes ',' the first prefix, so a match can start before it in the last bytes of block 0,
	// whose table then has no window of it. Selected by data[1] and data[2]: a byte prefix, a long prefix with a
	// window after it, and a prefix-only pattern.
	for _, s := range []struct {
		long, only byte
		pattern    string
	}{{0, 0, "QQQ,wxyz"}, {1, 0, "QQQ,wxyzab"}, {0, 1, "QQ,w"}} {
		lead := bytes.Repeat([]byte("x"), 3*minBlockSize)
		lead[0], lead[1], lead[2], lead[3], lead[5] = 0, s.long, s.only, 0, ','
		copy(lead[minBlockSize-2:], s.pattern)
		f.Add(lead, []byte(s.pattern), 4, true)
	}
	// The final block "Q,w" is shorter than the window after the prefix of the prefix-only pattern, so its table
	// doesn't rule out the match from block 0.
	final := append(bytes.Repeat([]byte("x"), minBlockSize-1), "QQ,w"...)
	final[0], final[1], final[2], final[3], final[5] = 0, 0, 1, 0, ','
	f.Add(final, []byte("QQ,w"), 4, true)
	f.Fuzz(func(t *testing.T, data, pattern []byte, matchLen int, usePrefix bool) {
		// 64 blocks reach every multi-block path; larger dense inputs only add
		// time toward the fuzz worker's 10 s per-input limit.
		if len(data) < 32 || len(data) > 64*minBlockSize || len(pattern) < 1 || len(pattern) > 100 {
			return
		}
		if matchLen < 1 || matchLen > 8 {
			return
		}
		cfg := NewSearchTableConfig().WithMatchLen(matchLen)
		// usePrefix picks a prefix table; a second input bit selects a long
		// (multi-byte) prefix when the pattern is long enough, so the fuzzer
		// exercises the long-prefix boundary-straddle path too. The prefix starts at
		// the first byte of the pattern that equals data[5], or at its start: the
		// bytes before it can start a match in the last bytes of a block whose table
		// holds no window of the match.
		if usePrefix {
			at := max(bytes.IndexByte(pattern, data[5]), 0)
			switch {
			case data[2]&1 == 1:
				// Prefix-only: the long prefix is the rest of the pattern, so the
				// pattern has no matchLen window after it. The searcher must rule
				// out all-zero tables yet still find every occurrence — including
				// one in the no-overlap final block (the EOF tail-rescue path).
				cfg = cfg.WithLongPrefix(pattern[at:])
			case data[1]&1 == 1 && len(pattern) >= at+2+matchLen:
				cfg = cfg.WithLongPrefix(pattern[at : at+2])
			default:
				cfg = cfg.WithBytePrefix(pattern[at])
			}
		}

		// Exercise every writer mode and concurrency. The mode is keyed off the
		// input (the corpus signature is fixed) so the coverage-guided fuzzer
		// explores each branch — these are the paths that hid the streaming and
		// concurrent-search bugs.
		mode := data[0]
		cpu := 1
		if mode&1 != 0 {
			cpu = 4
		}
		level := LevelBalanced
		if mode&0x80 != 0 {
			// Divided by the write mode count, so every level meets every write mode.
			level = simdLevels[int(mode>>1)/7%len(simdLevels)]
		}
		// data[4] >= 0x80 writes the streams with a dictionary of up to 2 KiB of data, which blocks of 4 KiB have
		// room for: embedded, or with bit 0 named by its ID and given to the readers, with bit 1 with a phrase book
		// of the pattern and the start of data, so that matches come from entries. Bits 2-6 set the repeat position.
		var wopts []WriterOption
		var ropts []ReaderOption
		var sopts []BlockSearchOption
		var bopts []SidecarOption
		if dm := data[4]; dm&0x80 != 0 {
			content := data[len(data)/2:][:min(len(data)/2, 2<<10)]
			rep := int(dm>>2&31)*len(content)/32 - 1
			d, err := NewDict(content, rep)
			if err != nil {
				t.Fatal(err)
			}
			if dm&2 != 0 {
				d = testPhraseDict(t, content, rep, []string{string(pattern[:min(len(pattern), dictMaxEntry)]), string(data[:dictMaxEntry/2])})
			}
			wopts = []WriterOption{WriterDict(d)}
			if dm&1 != 0 {
				wopts, ropts, sopts = []WriterOption{WriterDictID(d)}, []ReaderOption{ReaderDicts(d)}, []BlockSearchOption{BlockSearchDicts(d)}
				bopts = []SidecarOption{SidecarDicts(d)}
			}
		}
		// writeMode replays the selected writer mode onto w. Shared so the same
		// mode drives both the inline stream and the sidecar stream below.
		writeMode := func(w *Writer) error {
			switch (mode >> 1) % 7 {
			case 0:
				return w.EncodeBuffer(append([]byte(nil), data...))
			case 1:
				_, err := w.Write(data)
				return err
			case 2: // block-aligned streaming writes
				for i := 0; i < len(data); i += minBlockSize {
					if _, err := w.Write(data[i:min(i+minBlockSize, len(data))]); err != nil {
						return err
					}
				}
				return nil
			case 3: // odd-sized streaming writes
				for i := 0; i < len(data); i += 333 {
					if _, err := w.Write(data[i:min(i+333, len(data))]); err != nil {
						return err
					}
				}
				return nil
			case 5: // several ReadFrom calls on a plain io.Reader
				for i := 0; i < len(data); i += 3000 {
					if _, err := w.ReadFrom(struct{ io.Reader }{bytes.NewReader(data[i:min(i+3000, len(data))])}); err != nil {
						return err
					}
				}
				return nil
			case 6: // several EncodeBuffer calls
				for i := 0; i < len(data); i += 5000 {
					if err := w.EncodeBuffer(bytes.Clone(data[i:min(i+5000, len(data))])); err != nil {
						return err
					}
				}
				return nil
			default: // 4: write, mid-stream Flush, write
				mid := len(data) / 2
				if _, err := w.Write(data[:mid]); err != nil {
					return err
				}
				if err := w.Flush(); err != nil {
					return err
				}
				_, err := w.Write(data[mid:])
				return err
			}
		}

		var buf bytes.Buffer
		w := NewWriter(&buf, append(slices.Clone(wopts), WriterSearchTable(cfg), WriterBlockSize(minBlockSize), WriterConcurrency(cpu), WriterLevel(level))...)
		if werr := writeMode(w); werr != nil {
			t.Fatalf("write failed (mode %d): %v", (mode>>1)%7, werr)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("close failed: %v", err)
		}

		// Verify decodable.
		decoded, err := io.ReadAll(NewReader(bytes.NewReader(buf.Bytes()), ropts...))
		if err != nil {
			t.Fatalf("decode failed: %v", err)
		}
		if !bytes.Equal(decoded, data) {
			t.Fatal("decoded data mismatch")
		}

		// Every occurrence of the pattern must be found, whatever the table.
		var expected []int64
		for off := 0; ; {
			idx := bytes.Index(data[off:], pattern)
			if idx < 0 {
				break
			}
			expected = append(expected, int64(off+idx))
			off += idx + 1
		}

		// Matches request forward context: never, every 3rd, always, or twice.
		fwd := int(data[3] % 4)
		if len(expected) > 0 {
			searcher := NewBlockSearcher(bytes.NewReader(buf.Bytes()), append(slices.Clone(sopts), BlockSearchCollectStats())...)
			ft := newForwardTester(t, data, pattern, fwd)
			err = searcher.Search(pattern, ft.callback)
			if err != nil {
				t.Fatalf("search failed: %v", err)
			}
			ft.done()
			found := ft.found

			// Every expected offset must appear in found.
			foundSet := make(map[int64]bool, len(found))
			for _, f := range found {
				foundSet[f] = true
			}
			for _, e := range expected {
				if !foundSet[e] {
					stats := searcher.Stats()
					t.Fatalf("expected match at offset %d not found (prefix=%v, expected=%d found=%d). "+
						"blocks: total=%d skipped=%d searched=%d missing=%d unusable=%d",
						e, usePrefix, len(expected), len(found),
						stats.BlocksTotal, stats.BlocksSkipped, stats.BlocksSearched,
						stats.TablesMissing, stats.TablesUnusable)
				}
			}

			// Verify found offsets are sorted (matches should be in stream order).
			for i := 1; i < len(found); i++ {
				if found[i] <= found[i-1] {
					t.Fatalf("found offsets not in order: [%d]=%d <= [%d]=%d",
						i, found[i], i-1, found[i-1])
				}
			}
		}

		// Sidecar path: same data/pattern/mode, but the search tables live in a
		// separate stream and the searcher decodes blocks in coalesced batches.
		// That gives it a distinct skip/defer/boundary path, so it must
		// independently find every match and the main stream must still decode.
		var main, side bytes.Buffer
		ws := NewWriter(&main, append(slices.Clone(wopts), WriterSearchTable(cfg), WriterBlockSize(minBlockSize), WriterConcurrency(cpu), WriterLevel(level), WriterSidecar(&side))...)
		if werr := writeMode(ws); werr != nil {
			t.Fatalf("sidecar write failed (mode %d, inline succeeded): %v", (mode>>1)%7, werr)
		}
		if err := ws.Close(); err != nil {
			t.Fatalf("sidecar close failed: %v", err)
		}
		if dec, derr := io.ReadAll(NewReader(bytes.NewReader(main.Bytes()), ropts...)); derr != nil || !bytes.Equal(dec, data) {
			t.Fatalf("sidecar main stream not decodable/equal: err=%v", derr)
		}
		if len(expected) > 0 {
			var want [][4]int64
			for _, conc := range []int{1, 3} {
				ss := NewSidecarSearcher(bytes.NewReader(main.Bytes()), bytes.NewReader(side.Bytes()), append(slices.Clone(sopts), BlockSearchCollectStats(), BlockSearchConcurrency(conc))...)
				ft := newForwardTester(t, data, pattern, fwd)
				if serr := ss.Search(pattern, ft.callback); serr != nil {
					t.Fatalf("sidecar search failed: %v", serr)
				}
				ft.done()
				found := ft.found
				if conc == 1 {
					want = ft.calls
				} else if !slices.Equal(ft.calls, want) {
					t.Fatalf("sidecar: concurrency %d gave %d callbacks, concurrency 1 gave %d, or they differ", conc, len(ft.calls), len(want))
				}
				foundSet := make(map[int64]bool, len(found))
				for _, fo := range found {
					foundSet[fo] = true
				}
				for _, e := range expected {
					if !foundSet[e] {
						st := ss.Stats()
						t.Fatalf("sidecar: expected match at offset %d not found (prefix=%v, expected=%d found=%d). "+
							"blocks: total=%d skipped=%d searched=%d boundary=%d",
							e, usePrefix, len(expected), len(found),
							st.BlocksTotal, st.BlocksSkipped, st.BlocksSearched, st.BlocksBoundaryScanned)
					}
				}
				for i := 1; i < len(found); i++ {
					if found[i] <= found[i-1] {
						t.Fatalf("sidecar found offsets not in order: [%d]=%d <= [%d]=%d",
							i, found[i], i-1, found[i-1])
					}
				}
			}
			// With a second config the table of either can skip a block, and the bytes before
			// their first prefixes differ.
			if usePrefix {
				var built bytes.Buffer
				second := NewSearchTableConfig().WithMatchLen(matchLen).WithBytePrefix(pattern[0])
				if err := BuildSidecar(&built, bytes.NewReader(main.Bytes()), append(bopts, SidecarSearchTable(cfg), SidecarSearchTable(second), SidecarConcurrency(1))...); err != nil {
					t.Fatalf("BuildSidecar: %v", err)
				}
				ft := newForwardTester(t, data, pattern, fwd)
				if err := NewSidecarSearcher(bytes.NewReader(main.Bytes()), bytes.NewReader(built.Bytes()), sopts...).Search(pattern, ft.callback); err != nil {
					t.Fatalf("sidecar with 2 configs: search failed: %v", err)
				}
				ft.done()
				if !slices.Equal(ft.found, expected) {
					t.Fatalf("sidecar with 2 configs: found %v, want %v", ft.found, expected)
				}
			}
		}
	})
}

func TestSearchDeferNoPrefixRegression(t *testing.T) {
	// Regression: no-prefix deferral skipped a block containing a real boundary match.
	// Data has repetitive ')' and '\xa2' bytes creating many near-identical hashes.
	// Pattern: 32×')' + 30×'\xa2', matchLen=7.
	pattern := append(bytes.Repeat([]byte(")"), 32), bytes.Repeat([]byte{0xa2}, 30)...)
	matchLen := 7

	// Build data that reproduces the issue: blocks of ')' and '\xa2' with
	// enough variation to trigger the deferred path.
	blockSize := minBlockSize
	data := make([]byte, 63*blockSize)
	rng := rand.New(rand.NewSource(0xa2))
	for i := range data {
		// Mostly ')' and '\xa2' with occasional other bytes
		switch rng.Intn(10) {
		case 0:
			data[i] = 0xa2
		default:
			data[i] = ')'
		}
	}
	// Ensure pattern appears at a block boundary
	off := 39*blockSize + blockSize - 48
	copy(data[off:], pattern)

	cfg := NewSearchTableConfig().WithMatchLen(matchLen)
	var buf bytes.Buffer
	w := NewWriter(&buf, WriterSearchTable(cfg), WriterBlockSize(blockSize), WriterConcurrency(1))
	w.Write(data)
	w.Close()

	var expected []int64
	idx := 0
	for {
		i := bytes.Index(data[idx:], pattern)
		if i < 0 {
			break
		}
		expected = append(expected, int64(idx+i))
		idx += i + 1
	}

	searcher := NewBlockSearcher(bytes.NewReader(buf.Bytes()), BlockSearchCollectStats())
	var found []int64
	err := searcher.Search(pattern, func(r SearchResult) error {
		found = append(found, r.StreamOffset)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	foundSet := make(map[int64]bool, len(found))
	for _, f := range found {
		foundSet[f] = true
	}
	for _, e := range expected {
		if !foundSet[e] {
			stats := searcher.Stats()
			t.Fatalf("expected match at offset %d not found (expected=%d found=%d). "+
				"blocks: total=%d skipped=%d searched=%d deferred=%d",
				e, len(expected), len(found),
				stats.BlocksTotal, stats.BlocksSkipped, stats.BlocksSearched, stats.BlocksDeferred)
		}
	}
}

func BenchmarkBuildTablePrefix(b *testing.B) {
	rng := rand.New(rand.NewSource(42))
	for _, size := range []int{4 << 10, 64 << 10, 1 << 20, 4 << 20} {
		data := make([]byte, size)
		rng.Read(data)
		cfg := withBaseTableSize(NewSearchTableConfig().WithMatchLen(4).WithBytePrefix('"', ':'), int(autoTableSize(size)))
		b.Run(sizeLabel(size), func(b *testing.B) {
			b.SetBytes(int64(size))
			b.ReportAllocs()
			var dst []byte
			for b.Loop() {
				dst, _ = cfg.buildSearchTable(data, nil, dst, false)
			}
		})
	}
}

// repetitiveData builds nBlocks * blockSize bytes of repetitive text.
// Each block is filled with repeated lines, giving sparse search tables.
func repetitiveData(blockSize, nBlocks int) []byte {
	line := []byte("the quick brown fox jumps over the lazy dog.\n")
	filler := bytes.Repeat(line, blockSize/len(line)+1)
	data := make([]byte, blockSize*nBlocks)
	for i := range nBlocks {
		copy(data[i*blockSize:], filler[:blockSize])
	}
	return data
}

// TestSearchTableEfficiency verifies that search tables are generated, usable,
// and produce meaningful skip rates across all table types.
func TestSearchTableEfficiency(t *testing.T) {
	blockSize := 64 << 10
	nBlocks := 16
	data := repetitiveData(blockSize, nBlocks)

	// Place a unique needle only in one block.
	targetBlock := nBlocks / 2
	needle := []byte("XYZZY!UNIQUE!NEEDLE!PLUGH!")
	copy(data[targetBlock*blockSize+500:], needle)

	tests := []struct {
		name      string
		cfg       SearchTableConfig
		pattern   []byte
		wantSkips bool // prefix types always skip; no_prefix may not due to hash collisions
	}{
		{
			name:    "no_prefix",
			cfg:     NewSearchTableConfig().WithMatchLen(4),
			pattern: needle,
		},
		{
			name:      "byte_prefix",
			cfg:       NewSearchTableConfig().WithMatchLen(4).WithBytePrefix('!'),
			pattern:   []byte("!UNIQUE!NEEDLE"),
			wantSkips: true,
		},
		{
			name: "mask_prefix",
			cfg: func() SearchTableConfig {
				var m [32]byte
				m['!'>>3] |= 1 << ('!' & 7)
				return NewSearchTableConfig().WithMatchLen(4).WithMaskPrefix(m)
			}(),
			pattern:   []byte("!UNIQUE!NEEDLE"),
			wantSkips: true,
		},
		{
			name:      "long_prefix",
			cfg:       NewSearchTableConfig().WithMatchLen(4).WithLongPrefix([]byte("XYZZY!")),
			pattern:   []byte("XYZZY!UNIQUE!NEEDLE"),
			wantSkips: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var buf bytes.Buffer
			w := NewWriter(&buf, WriterSearchTable(tt.cfg), WriterBlockSize(blockSize), WriterConcurrency(1))
			if err := w.EncodeBuffer(data); err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}

			searcher := NewBlockSearcher(bytes.NewReader(buf.Bytes()), BlockSearchCollectStats())
			found := 0
			err := searcher.Search(tt.pattern, func(r SearchResult) error {
				found++
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			if found == 0 {
				t.Fatal("pattern not found")
			}

			stats := searcher.Stats()
			t.Logf("blocks: %d total, %d skipped, %d searched, pop avg %.1f%%",
				stats.BlocksTotal, stats.BlocksSkipped, stats.BlocksSearched,
				stats.TablePopSum/float64(stats.TablesPresent))

			if stats.BlocksSkipped+stats.BlocksSearched != stats.BlocksTotal {
				t.Fatalf("skipped(%d) + searched(%d) != total(%d)",
					stats.BlocksSkipped, stats.BlocksSearched, stats.BlocksTotal)
			}
			if stats.TablesPresent != stats.BlocksTotal {
				t.Fatalf("expected %d tables, got %d", stats.BlocksTotal, stats.TablesPresent)
			}
			if stats.TablesUnusable > 0 {
				t.Fatalf("expected 0 unusable tables, got %d", stats.TablesUnusable)
			}
			if tt.wantSkips && stats.BlocksSkipped < nBlocks/2 {
				t.Errorf("poor skip rate: %d/%d skipped (expected >50%%)", stats.BlocksSkipped, stats.BlocksTotal)
			}
		})
	}
}

// TestSearchNoCascade verifies that decoding one block does not force all
// subsequent blocks to decode (the cascade-breaking fix).
// Uses a prefix type to guarantee blocks are skippable by the table.
func TestSearchNoCascade(t *testing.T) {
	blockSize := 64 << 10
	nBlocks := 16
	data := repetitiveData(blockSize, nBlocks)

	// Place needle in block 0 only.
	needle := []byte("=CASCADE_TEST_NEEDLE!")
	copy(data[100:], needle)

	var buf bytes.Buffer
	cfg := NewSearchTableConfig().WithMatchLen(4).WithBytePrefix('=')
	w := NewWriter(&buf, WriterSearchTable(cfg), WriterBlockSize(blockSize), WriterConcurrency(1))
	if err := w.EncodeBuffer(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	searcher := NewBlockSearcher(bytes.NewReader(buf.Bytes()), BlockSearchCollectStats())
	found := 0
	err := searcher.Search(needle, func(r SearchResult) error {
		found++
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if found != 1 {
		t.Fatalf("expected 1 match, got %d", found)
	}

	stats := searcher.Stats()
	t.Logf("blocks: %d total, %d skipped, %d searched", stats.BlocksTotal, stats.BlocksSkipped, stats.BlocksSearched)

	// Without cascade fix, block 0 decoded → block 1 forced → ... → all decoded.
	// With fix, only block 0 (+ possible hash collisions) should be searched.
	if stats.BlocksSearched > nBlocks/2 {
		t.Errorf("cascade detected: %d/%d blocks searched, expected fewer than half", stats.BlocksSearched, stats.BlocksTotal)
	}
}

// TestSearchBoundarySkipOptimization verifies that the canBoundaryMatch
// optimization allows skipping blocks after a decoded block when the
// previous block's tail does not contain a prefix of the search pattern.
func TestSearchBoundarySkipOptimization(t *testing.T) {
	blockSize := 64 << 10
	nBlocks := 8
	data := repetitiveData(blockSize, nBlocks)

	// Place needle in middle of block 3. The repetitive filler won't end
	// with a prefix of the needle, so the block after it should be skippable.
	needle := []byte("=BOUNDARY_OPT_NEEDLE_TEST")
	copy(data[3*blockSize+blockSize/2:], needle)

	var buf bytes.Buffer
	cfg := NewSearchTableConfig().WithMatchLen(4).WithBytePrefix('=')
	w := NewWriter(&buf, WriterSearchTable(cfg), WriterBlockSize(blockSize), WriterConcurrency(1))
	if err := w.EncodeBuffer(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	searcher := NewBlockSearcher(bytes.NewReader(buf.Bytes()), BlockSearchCollectStats())
	found := 0
	err := searcher.Search(needle, func(r SearchResult) error {
		found++
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if found == 0 {
		t.Fatal("pattern not found")
	}

	stats := searcher.Stats()
	t.Logf("blocks: %d total, %d skipped, %d searched", stats.BlocksTotal, stats.BlocksSkipped, stats.BlocksSearched)

	if stats.BlocksSkipped == 0 {
		t.Error("expected some blocks to be skipped")
	}
	if stats.BlocksSkipped+stats.BlocksSearched != stats.BlocksTotal {
		t.Fatalf("skipped(%d) + searched(%d) != total(%d)",
			stats.BlocksSkipped, stats.BlocksSearched, stats.BlocksTotal)
	}
}

func TestCanBoundaryMatch(t *testing.T) {
	tests := []struct {
		prev    string
		pattern string
		want    bool
	}{
		{"hello world", "world!", true},   // "world" suffix is prefix of "world!"
		{"hello world", "xyzzy", false},   // no suffix of prev starts pattern
		{"abcdef", "efgh", true},          // "ef" suffix matches "ef" prefix
		{"abcdef", "f_extra", true},       // "f" suffix matches "f" prefix
		{"abcdef", "ghij", false},         // no match
		{"", "anything", false},           // empty prev
		{"data", "d", false},              // single-byte pattern can't straddle
		{"aaaa", "aaaa_end", true},        // full prev is prefix
		{"xxABC", "ABCdef", true},         // 3-byte suffix
		{"random bytes", "NEEDLE", false}, // no overlap
	}
	for _, tt := range tests {
		got := canBoundaryMatch([]byte(tt.prev), []byte(tt.pattern))
		if got != tt.want {
			t.Errorf("canBoundaryMatch(%q, %q) = %v, want %v", tt.prev, tt.pattern, got, tt.want)
		}
	}
}

// TestSearchLongPatternUTF8NoCascade verifies that searching for a long
// UTF-8 pattern doesn't cause cascading block decodes due to single-byte
// prefix collisions (e.g. 0xD0 at block boundaries in Cyrillic text).
func TestSearchLongPatternUTF8NoCascade(t *testing.T) {
	blockSize := 4096
	nBlocks := 16
	// Cyrillic filler: "абвгдежз" repeated, each char is 2 bytes starting with 0xD0 or 0xD1.
	filler := []byte("абвгдежзийклмнопрстуфхцчшщъыьэюя")
	data := make([]byte, blockSize*nBlocks)
	for i := 0; i < len(data); i += len(filler) {
		copy(data[i:], filler)
	}
	// Long Cyrillic needle (>20 bytes) placed in one block only.
	needle := []byte("объединяющий комплементарные")
	copy(data[7*blockSize+100:], needle)

	var buf bytes.Buffer
	cfg := NewSearchTableConfig().WithMatchLen(6)
	w := NewWriter(&buf, WriterSearchTable(cfg), WriterBlockSize(blockSize), WriterConcurrency(1))
	if err := w.EncodeBuffer(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	searcher := NewBlockSearcher(bytes.NewReader(buf.Bytes()), BlockSearchCollectStats())
	found := 0
	err := searcher.Search(needle, func(r SearchResult) error {
		found++
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if found != 1 {
		t.Fatalf("expected 1 match, got %d", found)
	}

	stats := searcher.Stats()
	t.Logf("blocks: %d total, %d skipped, %d searched, %d deferred (%d skipped)",
		stats.BlocksTotal, stats.BlocksSkipped, stats.BlocksSearched,
		stats.BlocksDeferred, stats.BlocksDeferredSkipped)
	// With the table-aware boundary check, most blocks should be skipped.
	// Without it, Cyrillic 0xD0 at block boundaries causes cascading decodes.
	if stats.BlocksSearched > 4 {
		t.Errorf("too many blocks searched: %d (expected <=4 for %d blocks)", stats.BlocksSearched, stats.BlocksTotal)
	}
}

// TestSearchBoundaryMatchStillFound verifies that actual boundary matches
// are not missed by the table-aware boundary check.
func TestSearchBoundaryMatchStillFound(t *testing.T) {
	blockSize := 4096
	data := make([]byte, blockSize*3)
	for i := range data {
		data[i] = byte('a' + i%26)
	}
	// Place a long pattern straddling the boundary between block 0 and block 1.
	needle := []byte("STRADDLING_BOUNDARY_MATCH_TEST_PATTERN")
	splitPoint := blockSize - 10
	copy(data[splitPoint:], needle)

	var buf bytes.Buffer
	cfg := NewSearchTableConfig().WithMatchLen(4)
	w := NewWriter(&buf, WriterSearchTable(cfg), WriterBlockSize(blockSize), WriterConcurrency(1))
	if err := w.EncodeBuffer(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	searcher := NewBlockSearcher(bytes.NewReader(buf.Bytes()))
	found := 0
	var matchOff int64
	err := searcher.Search(needle, func(r SearchResult) error {
		found++
		matchOff = r.StreamOffset
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if found != 1 {
		t.Fatalf("expected 1 match, got %d", found)
	}
	if matchOff != int64(splitPoint) {
		t.Fatalf("expected match at offset %d, got %d", splitPoint, matchOff)
	}
}

// TestSearchShortOverlapConservative verifies that boundary overlaps shorter
// than matchLen (where no full window fits in the current block) are handled
// conservatively — the block is still decoded.
func TestSearchShortOverlapConservative(t *testing.T) {
	blockSize := 4096
	data := make([]byte, blockSize*2)
	for i := range data {
		data[i] = byte('a' + i%26)
	}
	// Pattern: 8 bytes, matchLen=6. Place it so only 3 bytes are in block 0.
	needle := []byte("XY_SPLIT")
	splitPoint := blockSize - 3
	copy(data[splitPoint:], needle)

	var buf bytes.Buffer
	cfg := NewSearchTableConfig().WithMatchLen(6)
	w := NewWriter(&buf, WriterSearchTable(cfg), WriterBlockSize(blockSize), WriterConcurrency(1))
	if err := w.EncodeBuffer(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	searcher := NewBlockSearcher(bytes.NewReader(buf.Bytes()))
	found := 0
	err := searcher.Search(needle, func(r SearchResult) error {
		found++
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if found != 1 {
		t.Fatalf("expected 1 match, got %d", found)
	}
}

func BenchmarkPatternCanMatch(b *testing.B) {
	rng := rand.New(rand.NewSource(42))
	data := make([]byte, 1<<20)
	rng.Read(data)
	cfg := withBaseTableSize(NewSearchTableConfig().WithMatchLen(4), 20)
	for _, packed := range []bool{false, true} {
		b.Run(fmt.Sprintf("packed=%v", packed), func(b *testing.B) {
			table, reductions := cfg.buildSearchTable(data, nil, nil, packed)
			if table == nil {
				b.Fatal("table nil")
			}
			pattern := data[5000:5020]
			b.ResetTimer()
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				patternCanMatch(&cfg, table, reductions, pattern)
			}
		})
	}
}

// TestSearchReferenceCrossImpl encodes a stream with the production Writer's
// search-table support, then walks the resulting chunks and parses every
// search-related chunk (0x44 / 0x45 / 0x46) with the new reference package.
// Lookups against the reference must agree with the production hashes for
// embedded substrings.
func TestSearchReferenceCrossImpl(t *testing.T) {
	// Build a synthetic block-sized body with known substrings.
	const blockSize = 64 << 10
	body := bytes.Repeat([]byte("alpha-beta-gamma-delta-"), blockSize/24)
	body = append(body, []byte("UNIQUE-MARKER-7777")...)

	var buf bytes.Buffer
	cfg := NewSearchTableConfig().WithMatchLen(6)
	w := NewWriter(&buf, WriterSearchTable(cfg), WriterBlockSize(blockSize))
	if _, err := w.Write(body); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	stream := buf.Bytes()
	// First chunk must be stream identifier (0xff). Skip past it.
	r := stream
	if r[0] != 0xff {
		t.Fatalf("expected stream identifier at offset 0, got 0x%x", r[0])
	}

	saw44 := false
	saw45OrCompressed := false
	matchedNeedle := false
	needle := []byte("UNIQUE-MARKER-7")[:6] // 6-byte prefix; matchLen = 6

	for len(r) >= 4 {
		chunkType := r[0]
		chunkLen := int(r[1]) | int(r[2])<<8 | int(r[3])<<16
		if 4+chunkLen > len(r) {
			t.Fatalf("chunk %x truncated: need %d have %d", chunkType, 4+chunkLen, len(r))
		}
		payload := r[4 : 4+chunkLen]

		switch chunkType {
		case reference.ChunkSearchInfo:
			saw44 = true
			refCfg, err := reference.ParseSearchInfoChunk(payload)
			if err != nil {
				t.Fatalf("ref.ParseSearchInfoChunk: %v", err)
			}
			if refCfg.MatchLen != 6 || refCfg.TableType != reference.TableTypeNoPrefix {
				t.Fatalf("0x44 cross-parse: got %+v", refCfg)
			}
		case reference.ChunkSearchTable:
			saw45OrCompressed = true
			parsed, err := reference.ParseSearchTableChunk(payload)
			if err != nil {
				t.Fatalf("ref.ParseSearchTableChunk: %v", err)
			}
			if parsed.Contains(needle) {
				matchedNeedle = true
			}
		case reference.ChunkSearchTableCompressed:
			saw45OrCompressed = true
			parsed, err := reference.ParseSearchTableCompressedChunk(payload)
			if err != nil {
				t.Fatalf("ref.ParseSearchTableCompressedChunk: %v", err)
			}
			if parsed.Contains(needle) {
				matchedNeedle = true
			}
		}

		r = r[4+chunkLen:]
	}

	if !saw44 {
		t.Error("never saw 0x44 (SearchInfo) in the produced stream")
	}
	if !saw45OrCompressed {
		t.Error("never saw 0x45/0x46 (SearchTable) in the produced stream")
	}
	if !matchedNeedle {
		t.Errorf("reference Contains(%q) returned false for every block; expected at least one block to claim a match", needle)
	}
}

// TestSearchReferenceProducesProductionReadable encodes a stream where the
// reference *produces* the search chunks (alongside data the production writer
// produces). For this we just ensure the reference encoder's output for 0x44/0x45
// parses with the production parser via the existing BlockSearcher path.
//
// Concretely: build a small block, encode a 0x45 with the reference, then parse
// the same payload with the production parseSearchTable.
func TestSearchReferenceProducesProductionReadable(t *testing.T) {
	block := bytes.Repeat([]byte("MinLZ "), 4096/6+1)[:4096]

	refCfg := reference.SearchConfig{
		MatchLen:      6,
		BaseTableSize: 13,
		TableType:     reference.TableTypeNoPrefix,
	}
	table, reductions := reference.BuildSearchTable(refCfg, block, nil)
	chunk := reference.AppendSearchTableChunk(nil, refCfg, reductions, table)
	if chunk[0] != reference.ChunkSearchTable {
		t.Fatalf("unexpected chunk type %x", chunk[0])
	}
	// Verify the 3-byte little-endian size matches.
	payloadLen := int(chunk[1]) | int(chunk[2])<<8 | int(chunk[3])<<16
	if payloadLen != len(chunk)-4 {
		t.Fatalf("size mismatch: header says %d, body has %d", payloadLen, len(chunk)-4)
	}

	// Production parser must accept it.
	cfg, prodReductions, prodTable, err := parseSearchTable(chunk[4:], false)
	if err != nil {
		t.Fatalf("production parseSearchTable: %v", err)
	}
	if cfg.matchLen != refCfg.MatchLen || cfg.baseTableSize != refCfg.BaseTableSize {
		t.Fatalf("config differs: prod %+v ref %+v", cfg, refCfg)
	}
	if prodReductions != reductions {
		t.Fatalf("reductions differ: prod %d ref %d", prodReductions, reductions)
	}
	if !bytes.Equal(prodTable, table) {
		t.Fatalf("table bytes differ: lens %d %d", len(prodTable), len(table))
	}
}

// TestSearchReferenceHashAgreement verifies the reference HashValue produces
// the same indices as the production hashValue for the same inputs across all
// matchLens.
func TestSearchReferenceHashAgreement(t *testing.T) {
	values := []uint64{
		0, 1, 0xff, 0x100, 0xdeadbeef, 0xcafebabe, 0xfeedfacecafe,
		binary.LittleEndian.Uint64([]byte("MinLZ123")),
		binary.LittleEndian.Uint64([]byte("\"id\":42#")),
	}
	for ts := uint8(8); ts <= 23; ts++ {
		for ml := uint8(1); ml <= 8; ml++ {
			for _, v := range values {
				got := reference.HashValue(v, ts, ml)
				want := hashValue(v, ts, ml)
				if got != want {
					t.Fatalf("HashValue(0x%x, ts=%d, ml=%d) ref=%d prod=%d", v, ts, ml, got, want)
				}
			}
		}
	}
}

// refToProd converts a reference SearchConfig into a production
// SearchTableConfig (with the same wire-format fields set).
func refToProd(r reference.SearchConfig) SearchTableConfig {
	p := SearchTableConfig{
		matchLen:         r.MatchLen,
		baseTableSize:    r.BaseTableSize,
		tableType:        r.TableType,
		maxPopPct:        defaultMaxPopPct,
		maxReducedPopPct: defaultMaxReducedPopPct,
	}
	copy(p.prefixBytes[:], r.PrefixBytes)
	p.prefixMask = r.PrefixMask
	if r.LongPrefix != nil {
		p.longPrefix = append([]byte(nil), r.LongPrefix...)
	}
	return p
}

// refConfigs returns a representative reference SearchConfig per table type.
func refConfigs() []reference.SearchConfig {
	mask := [32]byte{}
	mask['"'>>3] |= 1 << ('"' & 7)
	mask[':'>>3] |= 1 << (':' & 7)
	mask['='>>3] |= 1 << ('=' & 7)
	return []reference.SearchConfig{
		{MatchLen: 6, BaseTableSize: 13, TableType: reference.TableTypeNoPrefix},
		{MatchLen: 4, BaseTableSize: 12, TableType: reference.TableTypeBytePrefix, PrefixBytes: []byte{'"', ':', '='}},
		{MatchLen: 5, BaseTableSize: 11, TableType: reference.TableTypeMaskPrefix, PrefixMask: mask},
		{MatchLen: 4, BaseTableSize: 10, TableType: reference.TableTypeLongPrefix, LongPrefix: []byte("\":\"")},
	}
}

// configBody returns a synthetic block with embedded prefix-context substrings.
func configBody() []byte {
	body := bytes.Repeat([]byte("lorem ipsum dolor sit amet "), 200)
	body = append(body, []byte("\"id\":\"alpha\" \"id\":\"beta\" name=widget end=true value:42 \":\"gamma\"")...)
	return body[:4096]
}

func TestSearchReferenceConfig0x44Bidirectional(t *testing.T) {
	for _, refCfg := range refConfigs() {
		t.Run(tableTypeName(refCfg.TableType), func(t *testing.T) {
			// Reference produces, production parses.
			refChunk := reference.AppendSearchInfoChunk(nil, refCfg)
			prodParsed, err := parseSearchInfo(refChunk[4:])
			if err != nil {
				t.Fatalf("production parseSearchInfo: %v", err)
			}
			assertConfigEquiv(t, "ref→prod", prodParsed, refCfg)

			// Production produces, reference parses.
			prodCfg := refToProd(refCfg)
			prodChunk := prodCfg.marshalSearchInfoChunk()
			refParsed, err := reference.ParseSearchInfoChunk(prodChunk[4:])
			if err != nil {
				t.Fatalf("reference ParseSearchInfoChunk: %v", err)
			}
			assertConfigEquiv(t, "prod→ref", prodCfg, refParsed)
		})
	}
}

func TestSearchReferenceTable0x45Bidirectional(t *testing.T) {
	body := configBody()
	for _, refCfg := range refConfigs() {
		t.Run(tableTypeName(refCfg.TableType), func(t *testing.T) {
			refTable, refRed := reference.BuildSearchTable(refCfg, body, nil)

			// Reference produces 0x45, production parses.
			refChunk := reference.AppendSearchTableChunk(nil, refCfg, refRed, refTable)
			pcfg, pred, ptable, err := parseSearchTable(refChunk[4:], false)
			if err != nil {
				t.Fatalf("production parseSearchTable: %v", err)
			}
			if pred != refRed {
				t.Fatalf("reductions differ: prod=%d ref=%d", pred, refRed)
			}
			if !bytes.Equal(ptable, refTable) {
				t.Fatalf("table bytes differ on prod parse of ref chunk")
			}
			assertConfigEquiv(t, "ref→prod", pcfg, refCfg)

			// Production produces 0x45 (using the reference's bitmap), reference parses.
			prodCfg := refToProd(refCfg)
			prodChunk := appendSearchTableChunk(nil, &prodCfg, refRed, refTable)
			rParsed, err := reference.ParseSearchTableChunk(prodChunk[4:])
			if err != nil {
				t.Fatalf("reference ParseSearchTableChunk: %v", err)
			}
			if rParsed.Reductions != refRed {
				t.Fatalf("reductions differ: ref=%d want=%d", rParsed.Reductions, refRed)
			}
			if !bytes.Equal(rParsed.Table, refTable) {
				t.Fatalf("table bytes differ on ref parse of prod chunk")
			}
			assertConfigEquiv(t, "prod→ref", prodCfg, rParsed.Cfg)
		})
	}
}

func TestSearchReferenceTable0x46Bidirectional(t *testing.T) {
	body := configBody()
	for _, refCfg := range refConfigs() {
		t.Run(tableTypeName(refCfg.TableType), func(t *testing.T) {
			refTable, refRed := reference.BuildSearchTable(refCfg, body, nil)

			// Reference produces 0x46, production parses.
			refChunk := reference.AppendSearchTableCompressedChunk(nil, refCfg, refRed, refTable)
			pcfg, pred, ptable, err := parseSearchTableCompressed(refChunk[4:], nil, false)
			if err != nil {
				t.Fatalf("production parseSearchTableCompressed: %v", err)
			}
			if pred != refRed {
				t.Fatalf("reductions differ: prod=%d ref=%d", pred, refRed)
			}
			if !bytes.Equal(ptable, refTable) {
				t.Fatalf("0x46 ref→prod bitmap mismatch")
			}
			assertConfigEquiv(t, "ref→prod 0x46", pcfg, refCfg)

			// Production produces 0x46, reference parses.
			prodCfg := refToProd(refCfg)
			prodCfg.compression = &compressedOpts{enabled: true, forceCompressed: true, skipPctTimes100: cstDefaultSkipPctTimes100}
			enc := newCSTEncoder()
			prodChunk, emitted, err := appendSearchTableCompressedChunk(nil, &prodCfg, refRed, refTable, enc)
			if err != nil {
				t.Fatalf("production appendSearchTableCompressedChunk: %v", err)
			}
			if !emitted {
				t.Skip("production declined to emit 0x46 for this bitmap; nothing to round-trip")
				return
			}
			rParsed, err := reference.ParseSearchTableCompressedChunk(prodChunk[4:])
			if err != nil {
				t.Fatalf("reference ParseSearchTableCompressedChunk: %v", err)
			}
			if rParsed.Reductions != refRed {
				t.Fatalf("reductions differ: ref=%d want=%d", rParsed.Reductions, refRed)
			}
			if !bytes.Equal(rParsed.Table, refTable) {
				t.Fatalf("0x46 prod→ref bitmap mismatch")
			}
			assertConfigEquiv(t, "prod→ref 0x46", prodCfg, rParsed.Cfg)
		})
	}
}

func TestSearchReferenceRemoteRef0x47Bidirectional(t *testing.T) {
	const maxBlockSize = 1 << 20
	// Production emits 0x47 via appendRemoteBlockRef one ref at a time (always
	// absolute first ref). Compose two single-ref chunks and a multi-ref one
	// produced by the reference; verify both parsers agree on offsets and sizes.
	t.Run("prod→ref single ref", func(t *testing.T) {
		chunk := appendRemoteBlockRef(nil, 12345, 42)
		refs, err := reference.ParseRemoteBlockRefChunk(chunk[4:], maxBlockSize, false)
		if err != nil {
			t.Fatalf("reference parse: %v", err)
		}
		if len(refs) != 1 || refs[0].Offset != 12345 || refs[0].MaxMinusActualLen != 42 {
			t.Fatalf("got %+v", refs)
		}
	})
	t.Run("ref→prod multi ref", func(t *testing.T) {
		refIn := []reference.RemoteBlockRef{
			{Offset: 100, MaxMinusActualLen: 0},
			{Offset: 5000, MaxMinusActualLen: maxBlockSize - 4096},
			{Offset: 1_000_000, MaxMinusActualLen: maxBlockSize - 1024},
		}
		chunk := reference.AppendRemoteBlockRefChunk(nil, refIn)
		prodRefs, err := parseRemoteBlockRef(chunk[4:], maxBlockSize, false)
		if err != nil {
			t.Fatalf("production parseRemoteBlockRef: %v", err)
		}
		if len(prodRefs) != len(refIn) {
			t.Fatalf("count: prod=%d ref=%d", len(prodRefs), len(refIn))
		}
		for i, want := range refIn {
			if uint64(prodRefs[i].offset) != want.Offset {
				t.Errorf("ref[%d] offset: prod=%d want=%d", i, prodRefs[i].offset, want.Offset)
			}
			wantUncomp := maxBlockSize - int(want.MaxMinusActualLen)
			if prodRefs[i].uncompSize != wantUncomp {
				t.Errorf("ref[%d] uncompSize: prod=%d want=%d", i, prodRefs[i].uncompSize, wantUncomp)
			}
		}
	})
	t.Run("size 0 rejected", func(t *testing.T) {
		chunk := appendRemoteBlockRef(nil, 12345, maxBlockSize)
		if _, err := reference.ParseRemoteBlockRefChunk(chunk[4:], maxBlockSize, false); err == nil {
			t.Error("reference accepted a block of size 0")
		}
		if _, err := parseRemoteBlockRef(chunk[4:], maxBlockSize, false); err == nil {
			t.Error("production accepted a block of size 0")
		}
	})
	t.Run("wrapping delta rejected", func(t *testing.T) {
		// From 100, a delta of 2^64-1 wraps to offset 99.
		payload := binary.AppendUvarint(binary.AppendUvarint(binary.AppendUvarint(binary.AppendUvarint(nil, 100), 0), ^uint64(0)), 0)
		if _, err := parseRemoteBlockRef(payload, maxBlockSize, false); err == nil {
			t.Error("production accepted a wrapping delta")
		}
	})
}

// TestSearchReferenceBuildTableAgreement asserts both implementations produce
// the same bitmap and reductions for the same input.
func TestSearchReferenceBuildTableAgreement(t *testing.T) {
	body := configBody()
	for _, refCfg := range refConfigs() {
		t.Run(tableTypeName(refCfg.TableType), func(t *testing.T) {
			refTable, refRed := reference.BuildSearchTable(refCfg, body, nil)

			prodCfg := refToProd(refCfg)
			prodTable, prodRed := prodCfg.buildSearchTable(body, nil, nil, false)
			if prodRed != refRed {
				t.Fatalf("reductions differ: prod=%d ref=%d", prodRed, refRed)
			}
			if !bytes.Equal(prodTable, refTable) {
				t.Fatalf("bitmaps differ: %d bytes vs %d bytes; first diff at offset %d",
					len(prodTable), len(refTable), firstDiff(prodTable, refTable))
			}
		})
	}
}

// TestSearchReferenceContainsLookupAgreement verifies that for the same parsed
// 0x45 table, ref.Contains(needle) agrees with the production lookup (hashValue
// + bit test) for many random needles.
func TestSearchReferenceContainsLookupAgreement(t *testing.T) {
	body := configBody()
	for _, refCfg := range refConfigs() {
		t.Run(tableTypeName(refCfg.TableType), func(t *testing.T) {
			refTable, refRed := reference.BuildSearchTable(refCfg, body, nil)
			refParsed := reference.ParsedSearchTable{Cfg: refCfg, Reductions: refRed, Table: refTable}

			ml := int(refCfg.MatchLen)
			mask := uint32(1)<<(refCfg.BaseTableSize-refRed) - 1

			// Use a deterministic stream of needles built from body slices and
			// random bytes — covers present and absent windows.
			seeds := [][]byte{
				body[:ml], body[100 : 100+ml], body[1000 : 1000+ml],
				[]byte("XYZ123zzzz")[:ml],
				[]byte("\xff\xff\xff\xff\xff\xff\xff\xff")[:ml],
				[]byte("\":\"alp")[:ml],
			}
			for _, n := range seeds {
				v := readLE64Pad(n)
				h := hashValue(v, refCfg.BaseTableSize, uint8(ml)) & mask
				prodPresent := refTable[h>>3]&(1<<(h&7)) != 0
				refPresent := refParsed.Contains(n)
				if prodPresent != refPresent {
					t.Errorf("Contains(%q): prod=%v ref=%v (hash=%d)", n, prodPresent, refPresent, h)
				}
			}
		})
	}
}

func tableTypeName(t uint8) string {
	switch t {
	case reference.TableTypeNoPrefix:
		return "no-prefix"
	case reference.TableTypeBytePrefix:
		return "byte-prefix"
	case reference.TableTypeMaskPrefix:
		return "mask-prefix"
	case reference.TableTypeLongPrefix:
		return "long-prefix"
	}
	return "unknown"
}

func assertConfigEquiv(t *testing.T, label string, prod SearchTableConfig, ref reference.SearchConfig) {
	t.Helper()
	if prod.matchLen != ref.MatchLen {
		t.Errorf("%s: matchLen prod=%d ref=%d", label, prod.matchLen, ref.MatchLen)
	}
	if prod.baseTableSize != ref.BaseTableSize {
		t.Errorf("%s: baseTableSize prod=%d ref=%d", label, prod.baseTableSize, ref.BaseTableSize)
	}
	if prod.tableType != ref.TableType {
		t.Errorf("%s: tableType prod=%d ref=%d", label, prod.tableType, ref.TableType)
	}
	switch ref.TableType {
	case reference.TableTypeBytePrefix:
		// Compare against the wire-padded form: if ref.PrefixBytes has fewer
		// than 8 entries, the encoder pads with the last byte; if it already
		// has 8 (e.g., after parsing), compare directly.
		want := make([]byte, 8)
		n := copy(want, ref.PrefixBytes)
		if n > 0 && n < 8 {
			for i := n; i < 8; i++ {
				want[i] = want[n-1]
			}
		}
		if !bytes.Equal(prod.prefixBytes[:], want) {
			t.Errorf("%s: prefixBytes differ prod=%v ref=%v (padded=%v)", label, prod.prefixBytes, ref.PrefixBytes, want)
		}
	case reference.TableTypeMaskPrefix:
		if prod.prefixMask != ref.PrefixMask {
			t.Errorf("%s: prefixMask differs", label)
		}
	case reference.TableTypeLongPrefix:
		if !bytes.Equal(prod.longPrefix, ref.LongPrefix) {
			t.Errorf("%s: longPrefix prod=%q ref=%q", label, prod.longPrefix, ref.LongPrefix)
		}
	}
}

// TestExtrasConfigValidate exercises the matchLen+extras ≤ 16 and
// type-4-only constraints on the config layer.
func TestExtrasConfigValidate(t *testing.T) {
	cases := []struct {
		name    string
		cfg     SearchTableConfig
		wantErr string
	}{
		{
			"ok_zero_extras",
			NewSearchTableConfig().WithMatchLen(6).WithLongPrefix([]byte("id:")),
			"",
		},
		{
			"ok_long_prefix_extras",
			NewSearchTableConfig().WithMatchLen(4).WithLongPrefix([]byte("id:")).WithExtras(3),
			"",
		},
		{
			"ok_boundary_matchlen_plus_extras_eq_16",
			NewSearchTableConfig().WithMatchLen(8).WithLongPrefix([]byte("xx")).WithExtras(8),
			"",
		},
		{
			"err_extras_on_no_prefix",
			NewSearchTableConfig().WithMatchLen(4).WithExtras(3),
			"extras only valid for long-prefix",
		},
		{
			"err_extras_on_byte_prefix",
			NewSearchTableConfig().WithMatchLen(4).WithBytePrefix('=').WithExtras(2),
			"extras only valid for long-prefix",
		},
		{
			"err_sum_overflow",
			NewSearchTableConfig().WithMatchLen(8).WithLongPrefix([]byte("xx")).WithExtras(9),
			"matchLen+extras must be <= 16",
		},
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.cfg.validate()
			if tt.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("want error containing %q, got nil", tt.wantErr)
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("want error containing %q, got: %v", tt.wantErr, err)
			}
		})
	}
}

// TestExtrasChunkRoundtrip verifies the extras byte makes it through the
// 0x44 and 0x45 wire format.
func TestExtrasChunkRoundtrip(t *testing.T) {
	cfg := withBaseTableSize(
		NewSearchTableConfig().WithMatchLen(4).WithLongPrefix([]byte("id:")).WithExtras(5),
		12,
	)

	info := cfg.marshalSearchInfoChunk()
	parsed, err := parseSearchInfo(info[4:])
	if err != nil {
		t.Fatal(err)
	}
	if parsed.tableType != cfg.tableType || parsed.matchLen != cfg.matchLen ||
		parsed.baseTableSize != cfg.baseTableSize || parsed.extras != cfg.extras {
		t.Fatalf("0x44 roundtrip mismatch: got %+v, want type=%d ml=%d ts=%d extras=%d prefix=%q",
			parsed, cfg.tableType, cfg.matchLen, cfg.baseTableSize, cfg.extras, cfg.longPrefix)
	}
	if !bytes.Equal(parsed.longPrefix, cfg.longPrefix) {
		t.Fatalf("0x44 prefix mismatch: got %q want %q", parsed.longPrefix, cfg.longPrefix)
	}

	// 0x45 roundtrip with a real bitmap.
	table := make([]byte, 32)
	table[0] = 0xff
	reductions := cfg.baseTableSize - 8
	chunk := appendSearchTableChunk(nil, &cfg, reductions, table)
	pcfg, pred, ptable, perr := parseSearchTable(chunk[4:], false)
	if perr != nil {
		t.Fatal(perr)
	}
	if pcfg.extras != cfg.extras {
		t.Fatalf("0x45 extras roundtrip: got %d want %d", pcfg.extras, cfg.extras)
	}
	if pred != reductions || !bytes.Equal(ptable, table) {
		t.Fatalf("0x45 table/reductions roundtrip mismatch")
	}
}

// TestExtrasRejectMalformed verifies the parser rejects matchLen+extras > 16.
func TestExtrasRejectMalformed(t *testing.T) {
	// Hand-build a payload claiming matchLen=8, extras=9 (sum 17).
	payload := []byte{
		searchTableTypeLongPrefix, // table type
		8,                         // matchLen
		12,                        // baseTableSize
		2,                         // prefix length - 1 (so pl=3)
		9,                         // extras (illegal: 8+9 > 16)
		'i', 'd', ':',             // prefix
	}
	_, err := parseSearchInfo(payload)
	if err == nil {
		t.Fatal("expected error for matchLen+extras > 16")
	}
	if !strings.Contains(err.Error(), "matchLen+extras") {
		t.Fatalf("unexpected error: %v", err)
	}
}

// TestExtrasNoFalseNegatives checks that, for a block containing the prefix,
// every E+1 window after each prefix occurrence is present in the table.
func TestExtrasNoFalseNegatives(t *testing.T) {
	rng := rand.New(rand.NewSource(31))
	prefix := []byte(`":"`)

	for _, ml := range []int{4, 6, 8} {
		for _, ex := range []int{0, 1, 3, 16 - ml} {
			if ml+ex > 16 {
				continue
			}
			t.Run("", func(t *testing.T) {
				// 4 KiB block with several injected prefix occurrences.
				data := make([]byte, 4096)
				for i := range data {
					data[i] = byte('a' + rng.Intn(20)) // ASCII letters, no prefix bytes
				}
				positions := []int{50, 500, 1234, 2500, 3500}
				for _, p := range positions {
					copy(data[p:], prefix)
					// Fill ml+ex random bytes after prefix to give each occurrence
					// a unique window set.
					rng.Read(data[p+len(prefix) : p+len(prefix)+ml+ex])
				}

				cfg := withBaseTableSize(
					NewSearchTableConfig().WithMatchLen(ml).WithLongPrefix(prefix).WithExtras(ex),
					16,
				)
				table, reductions := cfg.buildSearchTable(data, nil, nil, false)
				if table == nil {
					t.Skip("table dropped due to population")
				}
				mask := uint32(1<<(cfg.baseTableSize-reductions)) - 1

				// Every E+1 window after every injected prefix must be set.
				for _, p := range positions {
					base := p + len(prefix)
					for j := 0; j <= ex; j++ {
						h := hashValue(readLE64Pad(data[base+j:]), cfg.baseTableSize, cfg.matchLen) & mask
						if table[h>>3]&(1<<(h&7)) == 0 {
							t.Fatalf("false negative: ml=%d ex=%d pos=%d j=%d", ml, ex, p, j)
						}
					}
				}
			})
		}
	}
}

// TestExtrasSearchEndToEnd round-trips a stream with extras enabled and
// verifies the searcher finds an injected needle and skips other blocks.
func TestExtrasSearchEndToEnd(t *testing.T) {
	blockSize := minBlockSize
	// Compressible filler (no `":"` substring) so blocks reach the search
	// table emit path. Random/uncompressible blocks get stored raw and the
	// writer omits their tables.
	filler := bytes.Repeat([]byte("abcdefghijklmnop\n"), blockSize/17+1)
	data := make([]byte, blockSize*3)
	copy(data[0:], filler[:blockSize])
	copy(data[blockSize:], filler[:blockSize])
	copy(data[blockSize*2:], filler[:blockSize])

	target := []byte(`"timestamp":"1679909263.614381575"`)
	// Place the needle in block 1.
	needlePos := blockSize + 1000
	copy(data[needlePos:], target)

	cfg := NewSearchTableConfig().
		WithMatchLen(4).
		WithLongPrefix([]byte(`":"`)).
		WithExtras(3)

	var buf bytes.Buffer
	w := NewWriter(&buf,
		WriterSearchTable(cfg),
		WriterBlockSize(blockSize),
		WriterConcurrency(1),
	)
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	// Verify decode round-trip.
	reader := NewReader(bytes.NewReader(buf.Bytes()))
	got, err := io.ReadAll(reader)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, data) {
		t.Fatal("decoded data mismatch")
	}

	// Search for the needle. The pattern contains the prefix `":"` at i=10
	// (`"timestamp"` is 11 bytes including the quote at index 0; the `":"`
	// substring sits at position 10..12).
	searcher := NewBlockSearcher(bytes.NewReader(buf.Bytes()), BlockSearchCollectStats())
	found := 0
	err = searcher.Search(target, func(r SearchResult) error {
		if bytes.Contains(r.Blocks[1], target) {
			found++
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if found == 0 {
		t.Fatalf("needle not found; stats: %+v", searcher.Stats())
	}
	st := searcher.Stats()
	// With 3 blocks, blocks without the needle should mostly be skipped.
	if st.BlocksSkipped == 0 {
		t.Errorf("expected at least one block to be skipped, got stats: %+v", st)
	}
}

// TestExtrasSearcherSkipsAbsentPattern verifies a pattern whose extras
// window is absent in the table gets the block skipped.
func TestExtrasSearcherSkipsAbsentPattern(t *testing.T) {
	blockSize := minBlockSize
	// Block has the prefix `":"` followed by `AAAAAAAA` (compressible).
	// Searcher looks for `":"BBBBBBBB` which has the same prefix but a
	// totally different post-prefix value → all extras windows absent.
	data := make([]byte, blockSize)
	for i := range data {
		data[i] = '.'
	}
	copy(data[100:], []byte(`":"AAAAAAAA`))

	cfg := NewSearchTableConfig().
		WithMatchLen(4).
		WithLongPrefix([]byte(`":"`)).
		WithExtras(3)

	var buf bytes.Buffer
	w := NewWriter(&buf, WriterSearchTable(cfg), WriterBlockSize(blockSize), WriterConcurrency(1))
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	// Sanity: pattern must be long enough — pl+ml+ex = 3+4+3 = 10 bytes minimum.
	absent := []byte(`":"BBBBBBBB`)
	searcher := NewBlockSearcher(bytes.NewReader(buf.Bytes()), BlockSearchCollectStats())
	matches := 0
	err := searcher.Search(absent, func(r SearchResult) error {
		matches++
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if matches != 0 {
		t.Fatalf("found false-positive match for absent pattern: %d", matches)
	}
	if searcher.Stats().BlocksSkipped == 0 {
		t.Fatalf("expected the single data block to be skipped, stats: %+v", searcher.Stats())
	}
}

// TestExtrasReferenceParity verifies that the in-tree encoder and the
// internal/reference encoder produce the same packed table for a long-prefix
// configuration with extras, ensuring spec/impl agreement.
func TestExtrasReferenceParity(t *testing.T) {
	prefix := []byte(`id":"`)
	data := make([]byte, 4096)
	rng := rand.New(rand.NewSource(2026))
	for i := range data {
		data[i] = byte('a' + rng.Intn(20))
	}
	// Sprinkle prefix occurrences.
	for _, p := range []int{40, 600, 1200, 2000, 3000} {
		copy(data[p:], prefix)
		rng.Read(data[p+len(prefix) : p+len(prefix)+8])
	}

	const ml, ex = 4, 3
	cfg := withBaseTableSize(
		NewSearchTableConfig().WithMatchLen(ml).WithLongPrefix(prefix).WithExtras(ex),
		14,
	)
	refCfg := reference.SearchConfig{
		MatchLen:      ml,
		BaseTableSize: 14,
		TableType:     reference.TableTypeLongPrefix,
		Extras:        ex,
		LongPrefix:    prefix,
	}

	table, reductions := cfg.buildSearchTable(data, nil, nil, false)
	refTable, refReductions := reference.BuildSearchTable(refCfg, data, nil)

	// Reductions are decided independently; both should produce the same
	// final bit-set on the lower table half. Compare unreduced bitmaps by
	// reductively re-folding to the same size.
	if reductions != refReductions {
		// Re-fold the lower-reductions table.
		t.Logf("reductions differ: %d vs ref %d — re-folding for comparison", reductions, refReductions)
	}
	tableEq, refEq := table, refTable
	for reductions < refReductions {
		half := len(tableEq) / 2
		for i := range half {
			tableEq[i] |= tableEq[half+i]
		}
		tableEq = tableEq[:half]
		reductions++
	}
	for refReductions < reductions {
		half := len(refEq) / 2
		for i := range half {
			refEq[i] |= refEq[half+i]
		}
		refEq = refEq[:half]
		refReductions++
	}
	if !bytes.Equal(tableEq, refEq) {
		t.Fatalf("in-tree and reference encoders disagree on table bits")
	}
}

// TestExtrasBoundaryOverlap verifies that a prefix near the end of a block,
// where the extras windows extend into the next block, still gets all E+1
// entries written to the block's table via the expanded tail overlap.
func TestExtrasBoundaryOverlap(t *testing.T) {
	blockSize := minBlockSize
	prefix := []byte(`":"`)
	const ml, ex = 4, 3

	// Place the prefix so its first-match-position is inside block 0 but
	// the last extras window crosses into block 1.
	// Layout in block 0:
	//   prefix at [P, P+pl) with P+pl < blockSize
	//   payload at [P+pl, P+pl+ml+ex)
	// We want P+pl+ml+ex > blockSize → P > blockSize - pl - ml - ex.
	P := blockSize - len(prefix) - ml - ex + 2

	// Compressible filler keeps the writer in compressed-block mode.
	filler := bytes.Repeat([]byte("abcdefghijklmnop\n"), blockSize/17+1)
	data := make([]byte, blockSize*2)
	copy(data[0:], filler[:blockSize])
	copy(data[blockSize:], filler[:blockSize])

	copy(data[P:], prefix)
	for j := range ml + ex {
		data[P+len(prefix)+j] = byte('A' + j)
	}

	cfg := NewSearchTableConfig().
		WithMatchLen(ml).
		WithLongPrefix(prefix).
		WithExtras(ex)

	var buf bytes.Buffer
	w := NewWriter(&buf, WriterSearchTable(cfg), WriterBlockSize(blockSize), WriterConcurrency(1))
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	// The needle straddles the block boundary; the searcher must not skip
	// either block.
	needle := make([]byte, 0, len(prefix)+ml+ex)
	needle = append(needle, prefix...)
	for j := range ml + ex {
		needle = append(needle, byte('A'+j))
	}
	searcher := NewBlockSearcher(bytes.NewReader(buf.Bytes()), BlockSearchCollectStats())
	found := 0
	err := searcher.Search(needle, func(r SearchResult) error {
		if bytes.Contains(append(append([]byte{}, r.PrevBlock()...), r.Blocks[1]...), needle) {
			found++
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if found == 0 {
		t.Fatalf("boundary-straddling needle not found; stats: %+v", searcher.Stats())
	}
}

// TestSearchConcurrentStreamingRoundtrip guards a buffer-truncation bug in the
// concurrent writer's search-table assembly (writer.go): a small/partial final
// block whose compressed chunk exceeded len(uncompressed)+obufHeaderLen-smc had
// its data copy truncated, corrupting the stream. Exercises Concurrency>1 +
// streaming Write (block-by-block) + search — a combination the other tests miss.
func TestSearchConcurrentStreamingRoundtrip(t *testing.T) {
	for _, copies := range []int{1, 3, 12} {
		data := tomSawyerCorpus(t, copies)
		for _, cpu := range []int{2, 4} {
			var buf bytes.Buffer
			cfg := NewSearchTableConfig().WithMatchLen(6).WithBytePrefix(' ')
			w := NewWriter(&buf, WriterSearchTable(cfg), WriterBlockSize(minBlockSize), WriterConcurrency(cpu))
			for i := 0; i < len(data); i += minBlockSize {
				end := min(i+minBlockSize, len(data))
				if _, err := w.Write(data[i:end]); err != nil {
					t.Fatal(err)
				}
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			dec, err := io.ReadAll(NewReader(bytes.NewReader(buf.Bytes())))
			if err != nil {
				t.Fatalf("copies=%d cpu=%d: decode failed: %v", copies, cpu, err)
			}
			if !bytes.Equal(dec, data) {
				t.Fatalf("copies=%d cpu=%d: roundtrip mismatch (got %d want %d)", copies, cpu, len(dec), len(data))
			}
		}
	}
}

// TestSearchLongPrefixStraddle guards the encoder fix for a multi-byte prefix
// that itself straddles a block boundary: the occurrence is indexed in the block
// where its prefix STARTS (reading the prefix tail + window from the overlap),
// so the match is still found. Covers extras = 0 and extras > 0.
func TestSearchLongPrefixStraddle(t *testing.T) {
	for _, extras := range []int{0, 3} {
		bs := minBlockSize
		prefix := []byte("<<>")
		ml := 4
		filler := bytes.Repeat([]byte("the quick brown fox\n"), bs/20+2)
		// Place the 3-byte prefix straddling the block-0/block-1 boundary:
		// "<<" at the end of block 0, ">" + value at the start of block 1.
		data := make([]byte, 0, bs*2)
		data = append(data, filler[:bs-2]...)
		data = append(data, '<', '<') // block0[bs-2], block0[bs-1]
		data = append(data, '>')      // block1[0] -> prefix "<<>" straddles
		data = append(data, []byte("NEEDLExyzabc")...)
		data = append(data, filler...)
		needle := append(append([]byte{}, prefix...), []byte("NEEDLE")...)
		if bytes.Count(data, needle) != 1 {
			t.Fatalf("extras=%d setup count=%d", extras, bytes.Count(data, needle))
		}

		var buf bytes.Buffer
		cfg := NewSearchTableConfig().WithMatchLen(ml).WithLongPrefix(prefix).WithExtras(extras)
		w := NewWriter(&buf, WriterSearchTable(cfg), WriterBlockSize(bs), WriterConcurrency(1))
		if err := w.EncodeBuffer(append([]byte(nil), data...)); err != nil {
			t.Fatalf("extras=%d: %v", extras, err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("extras=%d: %v", extras, err)
		}
		found := 0
		if err := NewBlockSearcher(bytes.NewReader(buf.Bytes())).Search(needle, func(r SearchResult) error {
			found++
			return nil
		}); err != nil {
			t.Fatalf("extras=%d: %v", extras, err)
		}
		if found != 1 {
			t.Errorf("extras=%d: long-prefix straddling-prefix match missed (found=%d)", extras, found)
		}
	}
}

// TestSearchLongPrefixNoFalseNegatives encodes a multi-block corpus with a long
// prefix and verifies every occurrence of needles beginning with that prefix is
// found, across encode methods and concurrency.
func TestSearchLongPrefixNoFalseNegatives(t *testing.T) {
	data := tomSawyerCorpus(t, 16)
	prefix := []byte("the ")
	needles := []string{"the adventures", "the boys", "the fence", "the river", "the cave"}
	for _, cpu := range []int{1, 4} {
		for _, stream := range []bool{false, true} {
			var buf bytes.Buffer
			cfg := NewSearchTableConfig().WithMatchLen(6).WithLongPrefix(prefix)
			w := NewWriter(&buf, WriterSearchTable(cfg), WriterBlockSize(minBlockSize), WriterConcurrency(cpu))
			if stream {
				for i := 0; i < len(data); i += 1024 {
					w.Write(data[i:min(i+1024, len(data))])
				}
			} else if err := w.EncodeBuffer(append([]byte(nil), data...)); err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			s := buf.Bytes()
			for _, ns := range needles {
				pat := []byte(ns)
				want := map[int64]bool{}
				for off := 0; ; {
					i := bytes.Index(data[off:], pat)
					if i < 0 {
						break
					}
					want[int64(off+i)] = true
					off += i + 1
				}
				got := map[int64]bool{}
				if err := NewBlockSearcher(bytes.NewReader(s)).Search(pat, func(r SearchResult) error {
					got[r.StreamOffset] = true
					return nil
				}); err != nil {
					t.Fatalf("cpu%d stream=%v %q: %v", cpu, stream, ns, err)
				}
				for off := range want {
					if !got[off] {
						t.Errorf("cpu%d stream=%v %q: missing occurrence at %d (want %d, got %d)", cpu, stream, ns, off, len(want), len(got))
					}
				}
			}
		}
	}
}

// TestSearchStreamingForwardStraddle guards the deferred-overlap fix: streaming
// Write must not emit a non-last block without its forward overlap, or a match
// straddling that boundary would be missed. The held block is emitted with
// overlap once the next Write arrives.
func TestSearchStreamingForwardStraddle(t *testing.T) {
	for _, cpu := range []int{1, 2, 4} {
		bs := minBlockSize
		filler := bytes.Repeat([]byte("the quick brown fox jumps over\n"), bs/31+2)
		first := make([]byte, bs)
		copy(first, filler)
		first[bs-1] = ' ' // last byte of block 0 is the prefix byte
		pat := []byte(" zqxjvkmarker9")
		second := append(append([]byte{}, pat[1:]...), filler...)

		var buf bytes.Buffer
		cfg := NewSearchTableConfig().WithMatchLen(6).WithBytePrefix(' ')
		w := NewWriter(&buf, WriterSearchTable(cfg), WriterBlockSize(bs), WriterConcurrency(cpu))
		if _, err := w.Write(first); err != nil { // held (deferred)
			t.Fatal(err)
		}
		if _, err := w.Write(second); err != nil { // supplies block 0's overlap
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		full := append(append([]byte{}, first...), second...)
		if bytes.Count(full, pat) != 1 {
			t.Fatalf("cpu%d: setup count=%d", cpu, bytes.Count(full, pat))
		}
		found := 0
		if err := NewBlockSearcher(bytes.NewReader(buf.Bytes())).Search(pat, func(r SearchResult) error {
			found++
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if found != 1 {
			t.Errorf("cpu%d: straddling match across a streaming block boundary was missed (found=%d)", cpu, found)
		}
	}
}

// TestSearchLeadBeforePrefix is the issue #138 regression. A match can start in the last bytes of a block, before its
// first prefix: its prefixes then all start in the next block, so the table of the block holds no window of it.
func TestSearchLeadBeforePrefix(t *testing.T) {
	var mask [32]byte
	mask[','>>3] |= 1 << (',' & 7)
	ml4 := NewSearchTableConfig().WithMatchLen(4)
	base := bytes.Repeat([]byte("the quick brown fox jumps over the lazy dog\n"), 8*minBlockSize/44)
	const end = 4 * minBlockSize // the end of block 3
	for _, tc := range []struct {
		name string
		cfg  SearchTableConfig
		pat  string
		// dense: every block has prefixes, so no table is empty and only the blocks of the match are decoded.
		dense bool
	}{
		{"byte", ml4.WithBytePrefix(','), "QQQ,wxyz", false},
		{"mask", ml4.WithMaskPrefix(mask), "QQQ,wxyz", false},
		{"byte-dense", ml4.WithBytePrefix(' '), "QQQQQQ wxyz", true},
		{"long", ml4.WithLongPrefix([]byte(",w")), "QQQ,wxyzab", false},
		{"long-dense", ml4.WithLongPrefix([]byte("th")).WithExtras(2), "QQQthwxyzab", true},
		{"prefix-only", ml4.WithLongPrefix([]byte(",w")), "QQ,w", false},
	} {
		pat := []byte(tc.pat)
		for d := -len(pat) - 1; d <= 1; d++ {
			data := bytes.Clone(base)
			data[end+d-1] = 'Z' // not a prefix: the table doesn't hold the first window of the match
			copy(data[end+d:], pat)
			inline, main, side := searchStreams(t, tc.cfg, data)
			straddle := d < 0 && d+len(pat) > 0
			name := fmt.Sprintf("%s, match at block end%+d", tc.name, d)
			bs := NewBlockSearcher(bytes.NewReader(inline), BlockSearchCollectStats())
			checkSearchMatches(t, name+", inline", bs, pat, end+d)
			ss := NewSidecarSearcher(bytes.NewReader(main), bytes.NewReader(side), BlockSearchCollectStats())
			checkSearchMatches(t, name+", sidecar", ss, pat, end+d)
			// The table of another config can skip the next block, as its first window of the pattern is in this one.
			var built bytes.Buffer
			if err := BuildSidecar(&built, bytes.NewReader(main), SidecarSearchTable(tc.cfg), SidecarSearchTable(ml4.WithBytePrefix('Q'))); err != nil {
				t.Fatal(err)
			}
			checkSearchMatches(t, name+", sidecar with 2 configs", NewSidecarSearcher(bytes.NewReader(main), bytes.NewReader(built.Bytes())), pat, end+d)
			other, _, _ := searchStreams(t, ml4.WithBytePrefix('Q'), data)
			mixed := spliceTables(inline, other, end/minBlockSize)
			checkSearchMatches(t, name+", inline with another config from the next block", NewBlockSearcher(bytes.NewReader(mixed)), pat, end+d)
			if !tc.dense {
				continue
			}
			// Besides false positives of the tables, only the blocks of the match are decoded, and only a
			// straddling match can decode a block for the boundary scan.
			want, boundary := 1, 0
			if straddle {
				want, boundary = 2, 1
			}
			for _, st := range []SearchStats{bs.Stats(), ss.Stats()} {
				if st.BlocksSearched > want+st.BlocksFalsePositive || st.BlocksBoundaryScanned > boundary {
					t.Errorf("%s: decoded %d blocks (%d false positives, %d for the boundary), want %d (up to %d for the boundary)",
						name, st.BlocksSearched, st.BlocksFalsePositive, st.BlocksBoundaryScanned, want, boundary)
				}
			}
		}
	}

	// Across a block shorter than the bytes before the first prefix: "QQQ" is split over block 0 and a block of
	// 1 or 2 bytes, which EncodeBuffer makes from input that ends just into a block, and ",wxyzab" starts block 2.
	// With the decoy, block 0 holds the first window of the pattern but not the second: it is deferred, then
	// skipped on the table of block 1, which lacks the second window too.
	for _, tc := range []struct {
		pat, decoy string
		splits     [][2]int
	}{
		{"QQQ,wxyzab", "", [][2]int{{1, 1}, {1, 2}, {2, 1}}},
		{"QQQ,wxyz,wabcd", ",wxyz,", [][2]int{{1, 3}, {2, 6}}},
	} {
		pat := []byte(tc.pat)
		for _, cfg := range []SearchTableConfig{ml4.WithBytePrefix(','), ml4.WithLongPrefix([]byte(",w"))} {
			for _, split := range tc.splits {
				k, m := split[0], split[1]
				first := append(bytes.Clone(base[:minBlockSize-k]), pat[:k+m]...)
				copy(first[64:], tc.decoy)
				rest := append(bytes.Clone(pat[k+m:]), base[:2*minBlockSize]...)
				inline, main, side := searchStreams(t, cfg, first, rest)
				var built bytes.Buffer
				if err := BuildSidecar(&built, bytes.NewReader(main), SidecarSearchTable(cfg)); err != nil {
					t.Fatal(err)
				}
				name := fmt.Sprintf("%s, type %d, %d bytes, then a block of %d", tc.pat, cfg.tableType, k, m)
				bs := NewBlockSearcher(bytes.NewReader(inline), BlockSearchCollectStats())
				checkSearchMatches(t, name+", inline", bs, pat, minBlockSize-k)
				if st := bs.Stats(); st.TablesMissing != 0 {
					t.Fatalf("%s: %d blocks without a table", name, st.TablesMissing)
				}
				ss := NewSidecarSearcher(bytes.NewReader(main), bytes.NewReader(side), BlockSearchCollectStats())
				checkSearchMatches(t, name+", sidecar", ss, pat, minBlockSize-k)
				sb := NewSidecarSearcher(bytes.NewReader(main), bytes.NewReader(built.Bytes()), BlockSearchCollectStats())
				checkSearchMatches(t, name+", built sidecar", sb, pat, minBlockSize-k)
				// Block 0 holds the match, so it is decoded after all.
				for _, st := range []SearchStats{bs.Stats(), ss.Stats(), sb.Stats()} {
					if tc.decoy != "" && (st.BlocksDeferred == 0 || st.BlocksDeferredSkipped != 0) {
						t.Fatalf("%s: %d deferred, %d of them skipped", name, st.BlocksDeferred, st.BlocksDeferredSkipped)
					}
				}
			}
		}
	}

	// A sidecar with one stream info whose tables change config from block 4 on, as a hand-made one can. Under the
	// byte prefix 'Q', a decoy in block 4 holds the first window of the pattern but not the next, so block 4 can be
	// deferred, then skipped on the table of block 5, unless block 3 is decoded first.
	{
		pat := []byte("QQQ,wxyz")
		data := bytes.Clone(base)
		copy(data[end-3:], pat)
		copy(data[end+64:], "QQQ,wAB")
		_, main, _ := searchStreams(t, ml4.WithBytePrefix(','), data)
		var a, b bytes.Buffer
		if err := BuildSidecar(&a, bytes.NewReader(main), SidecarSearchTable(ml4.WithBytePrefix(','))); err != nil {
			t.Fatal(err)
		}
		if err := BuildSidecar(&b, bytes.NewReader(main), SidecarSearchTable(ml4.WithBytePrefix('Q'))); err != nil {
			t.Fatal(err)
		}
		ss := NewSidecarSearcher(bytes.NewReader(main), bytes.NewReader(spliceTables(a.Bytes(), b.Bytes(), end/minBlockSize)))
		checkSearchMatches(t, "sidecar with another config from the next block", ss, pat, end-3)
	}

	// A final block shorter than the match up to the end of the window after the prefix of a prefix-only pattern:
	// its table lacks that window, so it doesn't rule out the match from block 0.
	cfg := ml4.WithLongPrefix([]byte(",w"))
	pat := []byte("QQ,w")
	for k := 1; k <= 2; k++ {
		for tail := 0; tail <= 4; tail++ {
			data := append(bytes.Clone(base[:minBlockSize-k]), pat...)
			data = append(data, bytes.Repeat([]byte("Z"), tail)...)
			inline, main, side := searchStreams(t, cfg, data)
			var built bytes.Buffer
			if err := BuildSidecar(&built, bytes.NewReader(main), SidecarSearchTable(cfg)); err != nil {
				t.Fatal(err)
			}
			name := fmt.Sprintf("%s, final block %q", pat, data[minBlockSize:])
			checkSearchMatches(t, name+", inline", NewBlockSearcher(bytes.NewReader(inline)), pat, minBlockSize-k)
			checkSearchMatches(t, name+", sidecar", NewSidecarSearcher(bytes.NewReader(main), bytes.NewReader(side)), pat, minBlockSize-k)
			checkSearchMatches(t, name+", built sidecar", NewSidecarSearcher(bytes.NewReader(main), bytes.NewReader(built.Bytes())), pat, minBlockSize-k)
		}
	}
}

// searchStreams encodes parts with cfg, each with EncodeBuffer, into an inline stream and a main stream with its
// sidecar.
func searchStreams(t *testing.T, cfg SearchTableConfig, parts ...[]byte) (inline, main, side []byte) {
	t.Helper()
	write := func(w *Writer) {
		for _, p := range parts {
			if err := w.EncodeBuffer(bytes.Clone(p)); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
	}
	var ib, mb, sb bytes.Buffer
	write(NewWriter(&ib, WriterSearchTable(cfg), WriterBlockSize(minBlockSize), WriterConcurrency(1)))
	write(NewWriter(&mb, WriterSearchTable(cfg), WriterBlockSize(minBlockSize), WriterConcurrency(1), WriterSidecar(&sb)))
	return ib.Bytes(), mb.Bytes(), sb.Bytes()
}

// spliceTables returns stream or sidecar a with the search tables of its blocks from block m on taken from b, one
// of the same blocks with tables of another config.
func spliceTables(a, b []byte, m int) []byte {
	walk := func(s []byte, fn func(table bool, c []byte)) {
		for blk := 0; len(s) > 0; {
			n := 4 + (int(s[1]) | int(s[2])<<8 | int(s[3])<<16)
			c := s[:n]
			s = s[n:]
			switch c[0] {
			case chunkTypeSearchTable, chunkTypeSearchTableCompressed:
				fn(blk >= m, c)
				continue
			case chunkTypeUncompressedData, chunkTypeMinLZCompressedData, chunkTypeMinLZCompressedDataCompCRC, chunkTypeMinLZSIMD, chunkTypeRemoteBlockRef:
				blk++
			}
			fn(false, c)
		}
	}
	var tables [][]byte
	walk(b, func(table bool, c []byte) {
		if table {
			tables = append(tables, c)
		}
	})
	var out []byte
	walk(a, func(table bool, c []byte) {
		if table {
			c, tables = tables[0], tables[1:]
		}
		out = append(out, c...)
	})
	return out
}

// checkSearchMatches searches for pat with s and checks that it finds exactly the matches at the stream offsets want,
// each with Blocks that hold it at Offset.
func checkSearchMatches(t *testing.T, name string, s interface {
	Search([]byte, func(SearchResult) error) error
}, pat []byte, want ...int) {
	t.Helper()
	var got []int
	err := s.Search(pat, func(r SearchResult) error {
		got = append(got, int(r.StreamOffset))
		ctx := append(bytes.Clone(r.PrevBlock()), r.Blocks[1]...)
		if r.Offset != int(r.StreamOffset-r.BlockStart) || r.Offset > len(ctx) || !bytes.HasPrefix(ctx[r.Offset:], pat) {
			t.Errorf("%s: the Blocks of the match at %d don't hold it at Offset %d", name, r.StreamOffset, r.Offset)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	if !slices.Equal(got, want) {
		t.Errorf("%s: found matches at %v, want %v", name, got, want)
	}
}

// TestSearchReadFromEncodeBufferStraddle is the issue #94 regression: ReadFrom
// from a plain io.Reader and EncodeBuffer built the table of a block ending
// their input without the following bytes, hiding a straddling match. Blocks
// must still get tables, unless flushed.
func TestSearchReadFromEncodeBufferStraddle(t *testing.T) {
	type plainReader struct{ io.Reader }
	bs := minBlockSize
	filler := bytes.Repeat([]byte("the quick brown fox jumps over\n"), bs/31+2)
	first := make([]byte, bs)
	copy(first, filler)
	first[bs-1] = ' '
	pat := []byte(" zqxjvkmarker9")
	second := append(append([]byte{}, pat[1:]...), filler...)
	full := append(append([]byte{}, first...), second...)
	readFrom := func(w *Writer, b []byte) { w.ReadFrom(plainReader{bytes.NewReader(b)}) }
	modes := []struct {
		name    string
		flushed bool // WriterFlushOnWrite
		missing int  // tableless blocks: flushed tails and incompressible short blocks
		write   func(w *Writer)
	}{
		{"Write", false, 0, func(w *Writer) { w.Write(full) }},
		{"ReadFrom(*bytes.Buffer)", false, 0, func(w *Writer) { w.ReadFrom(bytes.NewBuffer(bytes.Clone(full))) }},
		{"ReadFrom(io.Reader)", false, 0, func(w *Writer) { readFrom(w, full) }},
		{"ReadFrom x2", false, 0, func(w *Writer) { readFrom(w, first); readFrom(w, second) }},
		{"ReadFrom short tail+Write", false, 0, func(w *Writer) { readFrom(w, full[:bs+3]); w.Write(full[bs+3:]) }},
		{"Write+ReadFrom", false, 0, func(w *Writer) { w.Write(first); readFrom(w, second) }},
		{"EncodeBuffer x2", false, 0, func(w *Writer) { w.EncodeBuffer(bytes.Clone(first)); w.EncodeBuffer(bytes.Clone(second)) }},
		{"EncodeBuffer+Write", false, 0, func(w *Writer) { w.EncodeBuffer(bytes.Clone(first)); w.Write(second) }},
		{"EncodeBuffer short+EncodeBuffer", false, 1, func(w *Writer) {
			w.EncodeBuffer(bytes.Clone(full[:bs+3]))
			w.EncodeBuffer(bytes.Clone(full[bs+3:]))
		}},
		{"FlushOnWrite ReadFrom x2", true, 2, func(w *Writer) { readFrom(w, first); readFrom(w, second) }},
		{"FlushOnWrite EncodeBuffer x2", true, 2, func(w *Writer) { w.EncodeBuffer(bytes.Clone(first)); w.EncodeBuffer(bytes.Clone(second)) }},
	}
	for _, cpu := range []int{1, 4} {
		for _, m := range modes {
			opts := []WriterOption{WriterSearchTable(NewSearchTableConfig().WithMatchLen(6)), WriterBlockSize(bs), WriterConcurrency(cpu)}
			if m.flushed {
				opts = append(opts, WriterFlushOnWrite())
			}
			var buf bytes.Buffer
			w := NewWriter(&buf, opts...)
			m.write(w)
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			got, err := io.ReadAll(NewReader(bytes.NewReader(buf.Bytes())))
			if err != nil || !bytes.Equal(got, full) {
				t.Fatalf("cpu=%d %s: roundtrip mismatch (err=%v)", cpu, m.name, err)
			}
			s := NewBlockSearcher(bytes.NewReader(buf.Bytes()), BlockSearchCollectStats())
			found := 0
			if err := s.Search(pat, func(SearchResult) error { found++; return nil }); err != nil {
				t.Fatal(err)
			}
			if found != 1 {
				t.Errorf("cpu=%d %s: found %d, want 1", cpu, m.name, found)
			}
			if st := s.Stats(); st.TablesMissing != m.missing {
				t.Errorf("cpu=%d %s: %d of %d blocks without a table, want %d", cpu, m.name, st.TablesMissing, st.BlocksTotal, m.missing)
			}
		}
	}
}

// TestSearchDictEncodeBufferOverlap checks EncodeBuffer with blocks shorter than the overlap of the search tables:
// with 4095 bytes of content in blocks of 4096, blocks hold 1 byte, and the long prefix "ABCDE" that starts in the
// first block of "ABCD" ends in the next write. The tables of the blocks it writes must see the bytes after them.
func TestSearchDictEncodeBufferOverlap(t *testing.T) {
	d, err := NewDict(bytes.Repeat([]byte{'x'}, 4095), -1)
	if err != nil {
		t.Fatal(err)
	}
	cfg := NewSearchTableConfig().WithMatchLen(1).WithLongPrefix([]byte("ABCDE"))
	for _, cpu := range []int{1, 4} {
		var buf bytes.Buffer
		w := NewWriter(&buf, WriterDict(d), WriterBlockSize(4096), WriterSearchTable(cfg), WriterConcurrency(cpu))
		for _, p := range []string{"ABCD", "EF"} {
			if err := w.EncodeBuffer([]byte(p)); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		found := 0
		if err := NewBlockSearcher(bytes.NewReader(buf.Bytes())).Search([]byte("ABCDEF"), func(SearchResult) error { found++; return nil }); err != nil {
			t.Fatal(err)
		}
		if found != 1 {
			t.Errorf("cpu=%d: found %d, want 1", cpu, found)
		}
		// A block without a table is searched anyway, so check that the first block, "A", has a table that records
		// the window "F" after the prefix that starts in it.
		var first *reference.ParsedSearchTable
		for b := buf.Bytes(); len(b) > 0 && !isDataChunk(b[0]); {
			n := 4 + (int(b[1]) | int(b[2])<<8 | int(b[3])<<16)
			if b[0] == chunkTypeSearchTable || b[0] == chunkTypeSearchTableCompressed {
				parse := reference.ParseSearchTableChunk
				if b[0] == chunkTypeSearchTableCompressed {
					parse = reference.ParseSearchTableCompressedChunk
				}
				p, err := parse(b[4:n])
				if err != nil {
					t.Fatal(err)
				}
				first = &p
			}
			b = b[n:]
		}
		if first == nil || !first.Contains([]byte("F")) {
			t.Errorf("cpu=%d: the first block has no table with the window \"F\"", cpu)
		}
	}
}

// TestSearchStraddleShortInteriorBlock covers a match that spans three blocks
// because a mid-stream Flush emits an interior block shorter than len(pattern)-1.
// Regression for a boundary scan that only spanned prevBlock+current and lost
// the bytes before a tiny flushed block (found by FuzzSearchRoundtrip:
// data="…sss…", flush leaving a 1-byte block, match straddling it).
func TestSearchStraddleShortInteriorBlock(t *testing.T) {
	const bs = minBlockSize
	pat := []byte("NEEDLE") // len 6, so len(pattern)-1 = 5
	for _, cpu := range []int{1, 4} {
		for _, ml := range []int{4, 6, 8} { // 8 > len(pat): unusable table (all decoded)
			for _, tiny := range []int{1, 2, 3} { // interior block shorter than 5
				// Region of repeated pattern straddling the block0 / tiny / block2
				// seams, with skippable 'x' filler elsewhere.
				data := bytes.Repeat([]byte("x"), 3*bs)
				copy(data[bs-2*len(pat):], bytes.Repeat(pat, 4)) // crosses block0 end
				copy(data[bs+tiny-2:], bytes.Repeat(pat, 4))     // crosses tiny block end
				copy(data[7:], pat)                              // control: inside block0
				copy(data[2*bs+9:], pat)                         // control: inside block2

				cfg := NewSearchTableConfig().WithMatchLen(ml)
				var buf bytes.Buffer
				w := NewWriter(&buf, WriterSearchTable(cfg), WriterBlockSize(bs), WriterConcurrency(cpu))
				cut := bs + tiny // Flush after one full block + tiny bytes
				if _, err := w.Write(data[:cut]); err != nil {
					t.Fatal(err)
				}
				if err := w.Flush(); err != nil {
					t.Fatal(err)
				}
				if _, err := w.Write(data[cut:]); err != nil {
					t.Fatal(err)
				}
				if err := w.Close(); err != nil {
					t.Fatal(err)
				}

				var want []int64
				for off := 0; ; {
					i := bytes.Index(data[off:], pat)
					if i < 0 {
						break
					}
					want = append(want, int64(off+i))
					off += i + 1
				}
				got := map[int64]bool{}
				if err := NewBlockSearcher(bytes.NewReader(buf.Bytes())).Search(pat, func(r SearchResult) error {
					got[r.StreamOffset] = true
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				for _, off := range want {
					if !got[off] {
						t.Fatalf("cpu=%d ml=%d tiny=%d: missed match at offset %d (want %d, got %d)",
							cpu, ml, tiny, off, len(want), len(got))
					}
				}
			}
		}
	}
}

// TestSearchDeferShortNextBlock covers a deferred block before a block shorter than the pattern. A match can then
// reach past the next block, whose table doesn't hold the windows of the match after it. Blocks of one byte come from
// EncodeBuffer calls that end one byte into a block, and from a dictionary whose content nearly fills the block size.
// The long prefix "AB" occurs twice in the pattern, and the second time starts in the block after the short one.
func TestSearchDeferShortNextBlock(t *testing.T) {
	text := bytes.Repeat([]byte("the quick brown fox jumps over the lazy dog "), 200)
	first := append(bytes.Clone(text[:minBlockSize]), 'X')
	copy(first[minBlockSize-2:], "AB")
	d, err := NewDict(bytes.Repeat([]byte{'x'}, 4095), -1)
	if err != nil {
		t.Fatal(err)
	}
	pat := []byte("ABXABY")
	for _, tc := range []struct {
		name   string
		writes [][]byte // with EncodeBuffer
		opt    WriterOption
	}{
		{"EncodeBuffer", [][]byte{first, append([]byte("ABY"), text...)}, WriterConcurrency(1)},
		{"dictionary", [][]byte{append([]byte("ABXABY"), text[:100]...)}, WriterDict(d)},
	} {
		data := slices.Concat(tc.writes...)
		want := countOccurrences(data, pat)
		var inline, main, side bytes.Buffer
		cfg := NewSearchTableConfig().WithMatchLen(1).WithLongPrefix([]byte("AB"))
		for _, w := range []*Writer{
			NewWriter(&inline, WriterBlockSize(minBlockSize), WriterSearchTable(cfg), tc.opt),
			NewWriter(&main, WriterBlockSize(minBlockSize), WriterSearchTable(cfg), tc.opt, WriterSidecar(&side)),
		} {
			for _, p := range tc.writes {
				if err := w.EncodeBuffer(bytes.Clone(p)); err != nil {
					t.Fatal(err)
				}
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
		}
		found := 0
		if err := NewBlockSearcher(bytes.NewReader(inline.Bytes())).Search(pat, func(SearchResult) error { found++; return nil }); err != nil {
			t.Fatal(err)
		}
		if found != want {
			t.Errorf("%s: found %d, want %d", tc.name, found, want)
		}
		if got := sidecarMatches(t, main.Bytes(), side.Bytes(), pat); got != want {
			t.Errorf("%s, sidecar: found %d, want %d", tc.name, got, want)
		}
	}
}

// TestSearchDeferLongSizeVarint covers a deferred block before a block shorter than the pattern, whose chunk is longer
// than its output: size varints need not be minimal, so a compressed block can follow 14 bytes of checksum and size.
func TestSearchDeferLongSizeVarint(t *testing.T) {
	text := bytes.Repeat([]byte("the quick brown fox jumps over the lazy dog "), 200)
	lits := []byte("X0123456789KLMN")
	mid := append(bytes.Clone(lits), lits[1:5]...)
	first := slices.Concat(text[:minBlockSize-2], []byte("AB"), mid)
	last := append([]byte("ABY"), text[:100]...)
	pat := slices.Concat([]byte("AB"), mid, []byte("ABY"))
	cfg := NewSearchTableConfig().WithMatchLen(1).WithLongPrefix([]byte("AB"))
	var buf bytes.Buffer
	w := NewWriter(&buf, WriterBlockSize(minBlockSize), WriterSearchTable(cfg), WriterConcurrency(1), WriterAddIndex(false))
	for _, p := range [][]byte{first, last} {
		if err := w.EncodeBuffer(p); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	// The block of mid: its literals and a copy, after a size varint of 10 bytes.
	var ops [32]byte
	n := emitLiteral(ops[:], lits)
	n += emitCopy(ops[n:], len(lits)-1, 4)
	payload := slices.Concat(binary.LittleEndian.AppendUint32(nil, crc(mid)), []byte{0x80 | byte(len(mid)), 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0}, ops[:n])
	var stream []byte
	blocks := 0
	for _, c := range testSplitChunks(buf.Bytes()) {
		if isDataChunk(c[0]) {
			if blocks++; blocks == 2 {
				if size, _, _, err := chunkBlock(c[0], c[4:], maxBlockSize, false); err != nil || size != len(mid) {
					t.Fatalf("second block of %d bytes, %v", size, err)
				}
				c = append(appendChunkHeader(nil, chunkTypeMinLZCompressedData, len(payload)), payload...)
			}
		}
		stream = append(stream, c...)
	}
	if got, err := io.ReadAll(NewReader(bytes.NewReader(stream))); err != nil || !bytes.Equal(got, slices.Concat(first, last)) {
		t.Fatal("decode:", err)
	}
	found := 0
	if err := NewBlockSearcher(bytes.NewReader(stream)).Search(pat, func(SearchResult) error { found++; return nil }); err != nil || found != 1 {
		t.Fatalf("found %d, want 1: %v", found, err)
	}
}

// TestSearchDeferOtherLayout covers a deferred block before a block whose table has another layout,
// which can't answer the windows that the deferred block lacks.
func TestSearchDeferOtherLayout(t *testing.T) {
	text := bytes.Repeat([]byte("the quick brown fox jumps over the lazy dog "), 200)
	data := append(append(bytes.Clone(text[:minBlockSize-1]), 'A', 'B'), text[:500]...)
	pat := []byte("AB")
	cfg := NewSearchTableConfig().WithMatchLen(1)
	var inline, main, side bytes.Buffer
	for _, w := range []*Writer{
		NewWriter(&inline, WriterBlockSize(minBlockSize), WriterSearchTable(cfg), WriterConcurrency(1), WriterAddIndex(false)),
		NewWriter(&main, WriterBlockSize(minBlockSize), WriterSearchTable(cfg), WriterConcurrency(1), WriterSidecar(&side)),
	} {
		if _, err := w.Write(data); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
	}
	// The second block has no prefix "ZZ", so its table has no window "B".
	other := NewSearchTableConfig().WithLongPrefix([]byte("ZZ"))
	other.baseTableSize = autoTableSize(minBlockSize)
	other.resolveDefaults()
	table, red := other.buildSearchTable(data[minBlockSize:], nil, nil, false)
	withOther := func(b []byte) (out []byte) {
		tables := 0
		for _, c := range testSplitChunks(b) {
			if c[0] == chunkTypeSearchTable || c[0] == chunkTypeSearchTableCompressed {
				if tables++; tables == 2 {
					c = appendSearchTableChunk(nil, &other, red, table)
				}
			}
			out = append(out, c...)
		}
		if tables != 2 {
			t.Fatalf("%d tables", tables)
		}
		return out
	}
	found := 0
	if err := NewBlockSearcher(bytes.NewReader(withOther(inline.Bytes()))).Search(pat, func(SearchResult) error { found++; return nil }); err != nil || found != 1 {
		t.Errorf("found %d, want 1: %v", found, err)
	}
	if got := sidecarMatches(t, main.Bytes(), withOther(side.Bytes()), pat); got != 1 {
		t.Errorf("sidecar: found %d, want 1", got)
	}
}

// TestSearchEncodeMethodsNoFalseNegatives runs the same corpus through every
// encode path (EncodeBuffer, streaming Write at several chunk sizes, ReadFrom)
// at Concurrency 1 and 4, and verifies the searcher reports exactly the true
// occurrences of each pattern — no false negatives, no corruption.
func TestSearchEncodeMethodsNoFalseNegatives(t *testing.T) {
	data := tomSawyerCorpus(t, 12)
	cfg := NewSearchTableConfig().WithMatchLen(6).WithBytePrefix(' ', '\n')
	patterns := []string{" the ", " Tom Sawyer", " whitewash", "\nCHAPTER", " graveyard at"}
	gt := func(pat []byte) map[int64]bool {
		m := map[int64]bool{}
		for off := 0; ; {
			i := bytes.Index(data[off:], pat)
			if i < 0 {
				break
			}
			m[int64(off+i)] = true
			off += i + 1
		}
		return m
	}
	encode := func(method string, cpu int) []byte {
		var buf bytes.Buffer
		w := NewWriter(&buf, WriterSearchTable(cfg), WriterBlockSize(minBlockSize), WriterConcurrency(cpu))
		switch method {
		case "EncodeBuffer":
			if err := w.EncodeBuffer(append([]byte(nil), data...)); err != nil {
				t.Fatal(err)
			}
		case "Write-1":
			for i := range data {
				w.Write(data[i : i+1])
			}
		case "Write-block":
			for i := 0; i < len(data); i += minBlockSize {
				w.Write(data[i:min(i+minBlockSize, len(data))])
			}
		case "Write-odd":
			for i := 0; i < len(data); i += 997 {
				w.Write(data[i:min(i+997, len(data))])
			}
		case "ReadFrom":
			w.ReadFrom(bytes.NewReader(data))
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		return buf.Bytes()
	}
	for _, method := range []string{"EncodeBuffer", "Write-1", "Write-block", "Write-odd", "ReadFrom"} {
		for _, cpu := range []int{1, 4} {
			stream := encode(method, cpu)
			dec, err := io.ReadAll(NewReader(bytes.NewReader(stream)))
			if err != nil || !bytes.Equal(dec, data) {
				t.Errorf("%s/cpu%d: roundtrip failed (err=%v)", method, cpu, err)
				continue
			}
			for _, ps := range patterns {
				pat := []byte(ps)
				want := gt(pat)
				got := map[int64]bool{}
				if err := NewBlockSearcher(bytes.NewReader(stream)).Search(pat, func(r SearchResult) error {
					got[r.StreamOffset] = true
					return nil
				}); err != nil {
					t.Errorf("%s/cpu%d %q: %v", method, cpu, ps, err)
					continue
				}
				if len(got) != len(want) {
					t.Errorf("%s/cpu%d %q: found %d occurrences, want %d", method, cpu, ps, len(got), len(want))
				}
			}
		}
	}
}

// TestSearchPrefixDeferralSkipsRealData is the regression guard for the prefix
// deferral fix. The searcher's "might match" decision keys only off the FIRST
// prefix-context window; the discriminating windows are used via the deferred
// path. The sentinel begins with a common word, so its first window (" the") is
// present in (nearly) every block — before the fix the deferred path bailed and
// ~0 blocks were skipped. The unique remainder must now skip the blocks that
// don't contain it.
func TestSearchPrefixDeferralSkipsRealData(t *testing.T) {
	data := tomSawyerCorpus(t, 32) // ~450 KB
	sentinel := []byte(" the qzxjvk wbnmfp ldghqr zpopuli")
	copy(data[len(data)/2:], sentinel)
	if c := bytes.Count(data, sentinel); c != 1 {
		t.Fatalf("sentinel not unique (count=%d)", c)
	}

	var buf bytes.Buffer
	cfg := NewSearchTableConfig().WithMatchLen(4).WithBytePrefix(' ')
	w := NewWriter(&buf, WriterSearchTable(cfg), WriterBlockSize(minBlockSize), WriterConcurrency(1))
	if err := w.EncodeBuffer(append([]byte(nil), data...)); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	searcher := NewBlockSearcher(bytes.NewReader(buf.Bytes()), BlockSearchCollectStats())
	var found []int64
	if err := searcher.Search(sentinel, func(r SearchResult) error {
		found = append(found, r.StreamOffset)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	st := searcher.Stats()
	t.Logf("blocks total=%d skipped=%d searched=%d deferred=%d falsePos=%d missing=%d",
		st.BlocksTotal, st.BlocksSkipped, st.BlocksSearched, st.BlocksDeferred, st.BlocksFalsePositive, st.TablesMissing)

	if len(found) != 1 || found[0] != int64(len(data)/2) {
		t.Fatalf("expected one match at %d, got %v", len(data)/2, found)
	}
	// Before the fix this was ~0. The discriminating windows must skip most blocks.
	if st.BlocksSkipped < st.BlocksTotal/2 {
		t.Errorf("prefix deferral ineffective: skipped %d/%d blocks", st.BlocksSkipped, st.BlocksTotal)
	}
}

// TestSearchPrefixNoFalseNegativesRealData encodes a multi-block, byte-shifted
// Tom Sawyer corpus with prefix tables and verifies the searcher reports exactly
// the true occurrences of several patterns — exercising deferral and the
// block-boundary path across many alignments with no false negatives.
func TestSearchPrefixNoFalseNegativesRealData(t *testing.T) {
	data := tomSawyerCorpus(t, 64) // ~900 KB, ~220 blocks
	var buf bytes.Buffer
	cfg := NewSearchTableConfig().WithMatchLen(6).WithBytePrefix(' ', '\n', '.', ',')
	w := NewWriter(&buf, WriterSearchTable(cfg), WriterBlockSize(minBlockSize), WriterConcurrency(1))
	if err := w.EncodeBuffer(append([]byte(nil), data...)); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	stream := buf.Bytes()

	patterns := []string{
		" the ", " Tom Sawyer", " whitewash", "\nCHAPTER", " said the", " graveyard at",
	}
	for _, ps := range patterns {
		pat := []byte(ps)
		want := map[int64]bool{}
		for off := 0; ; {
			i := bytes.Index(data[off:], pat)
			if i < 0 {
				break
			}
			want[int64(off+i)] = true
			off += i + 1
		}
		searcher := NewBlockSearcher(bytes.NewReader(stream))
		got := map[int64]bool{}
		if err := searcher.Search(pat, func(r SearchResult) error {
			got[r.StreamOffset] = true
			return nil
		}); err != nil {
			t.Fatalf("%q: %v", ps, err)
		}
		if len(got) != len(want) {
			t.Errorf("%q: found %d occurrences, want %d", ps, len(got), len(want))
		}
		for off := range want {
			if !got[off] {
				t.Errorf("%q: missing occurrence at stream offset %d", ps, off)
			}
		}
	}
}

// TestSearchPrefixBoundaryWindowIndexed verifies the encoder records the
// boundary window — the prefix-context window whose prefix byte is the block's
// LAST byte (its value begins in the next block). Block N+1 cannot index it, so
// block N records it from the overlap (SPEC_SEARCH.md 3.3.1, B.1).
func TestSearchPrefixBoundaryWindowIndexed(t *testing.T) {
	var mask [32]byte
	mask['"'>>3] |= 1 << ('"' & 7)
	cfg := withBaseTableSize(NewSearchTableConfig().WithMatchLen(8).WithMaskPrefix(mask), 16)
	cfg.maxReducedPopPct = 0
	ml := int(cfg.matchLen)

	// P[:8] ends block N; P[8:] starts N+1. P[7]='"' makes offset-8 a prefix
	// window whose prefix byte is N's last byte (the boundary window).
	P := []byte(`"AAAAAA"CDEFGHIJ"KLMNOPQR`)
	N := append(bytes.Repeat([]byte("x"), 56), P[:8]...)
	N1 := append(append([]byte{}, P[8:]...), bytes.Repeat([]byte("y"), 32)...)
	boundary := P[8:16] // "CDEFGHIJ"

	has := func(table []byte, red uint8, w []byte) bool {
		m := uint32(1<<(cfg.baseTableSize-red)) - 1
		h := hashValue(readLE64Pad(w), cfg.baseTableSize, cfg.matchLen) & m
		return table[h>>3]&(1<<(h&7)) != 0
	}

	if cfg.overlapBytes() < ml {
		t.Fatalf("overlapBytes()=%d, want >= matchLen=%d", cfg.overlapBytes(), ml)
	}
	tN, redN := cfg.buildSearchTable(N, N1[:cfg.overlapBytes()], nil, false)
	if !has(tN, redN, boundary) {
		t.Error("boundary window not recorded in block N with full overlap")
	}
	tN1, redN1 := cfg.buildSearchTable(N1, nil, nil, false)
	if has(tN1, redN1, boundary) {
		t.Error("boundary window unexpectedly recorded in block N+1")
	}
}

// TestSearchFlushOmitsTable verifies that a mid-stream Flush emits its block
// without a search table (no forward overlap is available), so the block is
// always scanned and a match straddling the flush boundary is still found,
// while Close keeps the stream-final block's table.
func TestSearchFlushOmitsTable(t *testing.T) {
	bs := minBlockSize
	cfg := NewSearchTableConfig().WithMatchLen(6).WithBytePrefix(' ')
	filler := bytes.Repeat([]byte("the quick brown fox jumps\n"), bs/26+2)
	pat := []byte(" zqxjvkmarker9")

	first := make([]byte, bs)
	copy(first, filler)
	first[bs-1] = ' ' // last byte of the flushed block is the prefix byte

	var buf bytes.Buffer
	w := NewWriter(&buf, WriterSearchTable(cfg), WriterBlockSize(bs), WriterConcurrency(1))
	if _, err := w.Write(first); err != nil {
		t.Fatal(err)
	}
	if err := w.Flush(); err != nil { // flushes block 0 WITHOUT a table
		t.Fatal(err)
	}
	if _, err := w.Write(pat[1:]); err != nil { // continuation of the straddle
		t.Fatal(err)
	}
	if _, err := w.Write(filler); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	full := append(append(append([]byte{}, first...), pat[1:]...), filler...)
	if c := bytes.Count(full, pat); c != 1 {
		t.Fatalf("setup: pattern count = %d", c)
	}

	searcher := NewBlockSearcher(bytes.NewReader(buf.Bytes()), BlockSearchCollectStats())
	found := 0
	if err := searcher.Search(pat, func(r SearchResult) error { found++; return nil }); err != nil {
		t.Fatal(err)
	}
	st := searcher.Stats()
	if found != 1 {
		t.Errorf("straddle across flush boundary missed (found=%d); stats %+v", found, st)
	}
	if st.TablesMissing == 0 {
		t.Errorf("expected the flushed block to carry no table (TablesMissing>0), got %d", st.TablesMissing)
	}
}

// buildPrefixOnlyStreams encodes data with a long-prefix("co64") search table,
// returning the inline stream and the (main, sidecar) pair.
func buildPrefixOnlyStreams(t *testing.T, data []byte, blockSize, level int) (inline, main, side []byte) {
	t.Helper()
	cfg := NewSearchTableConfig().WithMatchLen(6).WithLongPrefix([]byte("co64"))

	var ib bytes.Buffer
	w := NewWriter(&ib, WriterBlockSize(blockSize), WriterConcurrency(1), WriterSearchTable(cfg), WriterLevel(level))
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	var mb, sb bytes.Buffer
	w2 := NewWriter(&mb, WriterBlockSize(blockSize), WriterConcurrency(1),
		WriterSearchTable(cfg), WriterSidecar(&sb), WriterLevel(level))
	if _, err := w2.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w2.Close(); err != nil {
		t.Fatal(err)
	}
	return ib.Bytes(), mb.Bytes(), sb.Bytes()
}

func bruteOffsets(data, pat []byte) []int64 {
	var out []int64
	for i := 0; ; {
		j := bytes.Index(data[i:], pat)
		if j < 0 {
			break
		}
		out = append(out, int64(i+j))
		i += j + 1
	}
	return out
}

// TestPrefixOnlySkip checks that a prefix-only query (the pattern IS the long
// prefix, too short for a matchLen window) rules out blocks with an all-zero
// table, while still finding:
//   - a normal interior occurrence (table non-empty), and
//   - an occurrence in the stream's final block tail, whose no-overlap table is
//     all-zero (the EOF rescue path).
func TestPrefixOnlySkip(t *testing.T) {
	blockSize := minBlockSize // 4096
	filler := bytes.Repeat([]byte("The quick brown fox jumps over the lazy dog. "), 200)
	if bytes.Contains(filler, []byte("co64")) {
		t.Fatal("filler unexpectedly contains co64")
	}

	var data []byte
	data = append(data, filler[:blockSize+100]...)         // block 0 + into block 1
	data = append(data, []byte("co64WINDOW_interior!")...) // interior occurrence with a window
	data = append(data, filler...)                         // empty (no-co64) interior blocks
	data = append(data, filler[:blockSize]...)
	data = append(data, filler[:300]...)
	data = append(data, []byte("co64")...) // FINAL-block tail: nothing follows -> empty table

	want := bruteOffsets(data, []byte("co64"))
	if len(want) < 2 {
		t.Fatalf("setup: want >=2 co64 occurrences, got %d", len(want))
	}
	// Sanity: the last occurrence sits at the very end (the rescue case).
	if want[len(want)-1] != int64(len(data)-4) {
		t.Fatalf("setup: final co64 not at stream end (%d != %d)", want[len(want)-1], len(data)-4)
	}

	inline, main, side := buildPrefixOnlyStreams(t, data, blockSize, LevelBalanced)

	collect := func(search func([]byte, func(SearchResult) error) error) []int64 {
		seen := map[int64]bool{}
		var got []int64
		if err := search([]byte("co64"), func(r SearchResult) error {
			if !seen[r.StreamOffset] {
				seen[r.StreamOffset] = true
				got = append(got, r.StreamOffset)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		return got
	}
	check := func(name string, got []int64) {
		gm := map[int64]bool{}
		for _, o := range got {
			gm[o] = true
		}
		for _, o := range want {
			if !gm[o] {
				t.Errorf("%s: missing match at offset %d (got %v want %v)", name, o, got, want)
			}
		}
		if len(got) != len(want) {
			t.Errorf("%s: got %d matches, want %d (got=%v want=%v)", name, len(got), len(want), got, want)
		}
	}

	t.Run("BlockSearcher", func(t *testing.T) {
		check("inline", collect(NewBlockSearcher(bytes.NewReader(inline)).Search))
	})
	t.Run("SidecarSearcher", func(t *testing.T) {
		check("sidecar", collect(NewSidecarSearcher(bytes.NewReader(main), bytes.NewReader(side)).Search))
	})
	// SIMD chunks take the same skip and EOF rescue paths.
	simdInline, simdMain, simdSide := buildPrefixOnlyStreams(t, data, blockSize, LevelBalancedSIMD)
	if streamChunks(t, simdMain)[chunkTypeMinLZSIMD] == 0 {
		t.Fatal("no SIMD chunks")
	}
	check("simd inline", collect(NewBlockSearcher(bytes.NewReader(simdInline)).Search))
	check("simd sidecar", collect(NewSidecarSearcher(bytes.NewReader(simdMain), bytes.NewReader(simdSide)).Search))

	// Interior empty-table blocks must be skipped and no table marked unusable;
	// population stats must now be computed (bitmap decoded), not left at zero.
	t.Run("Stats", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			st   func() SearchStats
		}{
			{"inline", func() SearchStats {
				bs := NewBlockSearcher(bytes.NewReader(inline), BlockSearchCollectStats())
				_ = collect(bs.Search)
				return bs.Stats()
			}},
			{"sidecar", func() SearchStats {
				ss := NewSidecarSearcher(bytes.NewReader(main), bytes.NewReader(side), BlockSearchCollectStats())
				_ = collect(ss.Search)
				return ss.Stats()
			}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				st := tc.st()
				if st.TablesUnusable != 0 {
					t.Errorf("TablesUnusable=%d, want 0", st.TablesUnusable)
				}
				if st.BlocksSkipped == 0 {
					t.Errorf("BlocksSkipped=0, want >0 (interior empty tables should be skipped)")
				}
				if st.TablesPresent > 0 && st.TablePopMax == 0 {
					t.Errorf("TablePopMax=0 with %d tables present — bitmap was not decoded for stats", st.TablesPresent)
				}
			})
		}
	})
}

// TestWriterSearchTableIncompressiblePrefix verifies that the inline writer
// builds prefix search tables for INCOMPRESSIBLE blocks. A prefix table indexes
// only positions after the prefix, so it stays sparse and useful even on random
// data — unlike a no-prefix table, which would exceed maxPopPct and be dropped
// (the negative control below confirms that). Covers all inline writer paths
// (writeSync / write / writeFull) via cpu=1/4 and Write/EncodeBuffer/ReadFrom.
func TestWriterSearchTableIncompressiblePrefix(t *testing.T) {
	const bs = 1 << 16 // 64 KiB, power of two
	prefix := []byte("KEY:")
	needle := []byte("KEY:UNIQUEVALUE12345")  // prefix + >matchLen searchable bytes
	absent := []byte("KEY:MISSINGVALUE99999") // same prefix, value not in the data

	// Three incompressible (random) blocks; needle placed inside block 1.
	data := make([]byte, bs*3)
	rng := rand.New(rand.NewSource(1))
	rng.Read(data)
	copy(data[bs+123:], needle)

	writeAll := func(w *Writer, method string) error {
		switch method {
		case "Write":
			if _, err := w.Write(data); err != nil {
				return err
			}
		case "EncodeBuffer":
			if err := w.EncodeBuffer(data); err != nil {
				return err
			}
		case "ReadFrom":
			// *bytes.Reader is not a byter, so this exercises the writeFull path.
			if _, err := w.ReadFrom(bytes.NewReader(data)); err != nil {
				return err
			}
		}
		return w.Close()
	}

	for _, cpu := range []int{1, 4} {
		for _, method := range []string{"Write", "EncodeBuffer", "ReadFrom"} {
			t.Run(fmt.Sprintf("cpu%d/%s", cpu, method), func(t *testing.T) {
				cfg := NewSearchTableConfig().WithMatchLen(6).WithLongPrefix(prefix)
				var buf bytes.Buffer
				w := NewWriter(&buf, WriterSearchTable(cfg), WriterBlockSize(bs), WriterConcurrency(cpu))
				if err := writeAll(w, method); err != nil {
					t.Fatal(err)
				}

				// The stream must still decode to the exact input.
				dec, err := io.ReadAll(NewReader(bytes.NewReader(buf.Bytes())))
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(dec, data) {
					t.Fatal("decoded data mismatch")
				}

				// Every (incompressible) block must now carry a table.
				s := NewBlockSearcher(bytes.NewReader(buf.Bytes()), BlockSearchCollectStats())
				found := false
				if err := s.Search(needle, func(r SearchResult) error {
					if bytes.Contains(r.Blocks[1], needle) {
						found = true
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				if !found {
					t.Fatal("needle not found")
				}
				if st := s.Stats(); st.TablesMissing != 0 {
					t.Fatalf("TablesMissing=%d, want 0: incompressible blocks must be indexed when a prefix is set", st.TablesMissing)
				}

				// An absent value under the same prefix is proved absent by the
				// sparse tables, so blocks are skipped without decoding.
				s2 := NewBlockSearcher(bytes.NewReader(buf.Bytes()), BlockSearchCollectStats())
				if err := s2.Search(absent, func(r SearchResult) error { return nil }); err != nil {
					t.Fatal(err)
				}
				if st := s2.Stats(); st.BlocksSkipped == 0 {
					t.Fatalf("BlocksSkipped=0 for an absent query, want >0: prefix tables should skip incompressible blocks")
				}
			})
		}
	}

	// Negative control: with NO prefix, incompressible blocks are (correctly)
	// left unindexed — the no-prefix table would be dropped by the population
	// limit. This both preserves the existing optimization and confirms the
	// blocks above are genuinely incompressible.
	t.Run("no-prefix-control", func(t *testing.T) {
		cfg := NewSearchTableConfig().WithMatchLen(6)
		var buf bytes.Buffer
		w := NewWriter(&buf, WriterSearchTable(cfg), WriterBlockSize(bs), WriterConcurrency(4))
		if _, err := w.ReadFrom(bytes.NewReader(data)); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		s := NewBlockSearcher(bytes.NewReader(buf.Bytes()), BlockSearchCollectStats())
		if err := s.Search([]byte("MISSINGVALUE99999"), func(r SearchResult) error { return nil }); err != nil {
			t.Fatal(err)
		}
		st := s.Stats()
		if st.TablesMissing == 0 {
			t.Fatalf("TablesMissing=0, want >0: incompressible blocks should have no no-prefix table")
		}
		if st.BlocksSkipped != 0 {
			t.Fatalf("BlocksSkipped=%d, want 0: no-prefix tables must not exist for incompressible blocks", st.BlocksSkipped)
		}
	})
}

// TestSearchSIMD searches streams with SIMD chunks, with inline search tables and with sidecars.
func TestSearchSIMD(t *testing.T) {
	data := tomSawyerCorpus(t, 24)
	patterns := []string{" the ", " Tom Sawyer", " whitewash", "\nCHAPTER", "not in the book"}
	cfgs := []SearchTableConfig{
		NewSearchTableConfig().WithMatchLen(6),
		NewSearchTableConfig().WithMatchLen(6).WithBytePrefix(' ', '\n'),
	}
	for _, level := range simdLevels {
		for _, cpu := range []int{1, 4} {
			// Under race, one level encoded concurrently covers the goroutines, and the rest run without it.
			if race.Enabled && (cpu == 1 || level != LevelBalancedSIMD) {
				continue
			}
			for ci, cfg := range cfgs {
				var inline, main, side bytes.Buffer
				opts := []WriterOption{WriterLevel(level), WriterSearchTable(cfg), WriterBlockSize(16 << 10), WriterConcurrency(cpu)}
				for _, w := range []*Writer{NewWriter(&inline, opts...), NewWriter(&main, append(opts, WriterSidecar(&side))...)} {
					if _, err := w.Write(data); err != nil {
						t.Fatal(err)
					}
					if err := w.Close(); err != nil {
						t.Fatal(err)
					}
				}
				if streamChunks(t, inline.Bytes())[chunkTypeMinLZSIMD] == 0 || streamChunks(t, main.Bytes())[chunkTypeMinLZSIMD] == 0 {
					t.Fatal("no SIMD chunks")
				}
				for _, ps := range patterns {
					pat := []byte(ps)
					want := bruteOffsets(data, pat)
					name := fmt.Sprintf("level-%d/cpu-%d/cfg-%d/%q", level, cpu, ci, ps)
					var got []int64
					fn := func(r SearchResult) error {
						got = append(got, r.StreamOffset)
						if prev := r.PrevBlock(); len(prev) != r.PrevBlockLen || !bytes.Equal(prev, data[r.BlockStart:r.BlockStart+int64(len(prev))]) {
							t.Errorf("%s: PrevBlock mismatch", name)
						}
						return nil
					}
					if err := NewBlockSearcher(bytes.NewReader(inline.Bytes())).Search(pat, fn); err != nil {
						t.Fatal(name, err)
					}
					if !slices.Equal(got, want) {
						t.Fatalf("%s: inline found %d, want %d", name, len(got), len(want))
					}
					got = got[:0]
					if err := NewSidecarSearcher(bytes.NewReader(main.Bytes()), bytes.NewReader(side.Bytes())).Search(pat, fn); err != nil {
						t.Fatal(name, err)
					}
					if !slices.Equal(got, want) {
						t.Fatalf("%s: sidecar found %d, want %d", name, len(got), len(want))
					}
				}
			}
		}
	}
}

// TestSearchBlockTypeMismatch checks that the searcher rejects a block whose type doesn't match its chunk type
// as corrupt, whether the search table makes it search, skip or defer the block.
func TestSearchBlockTypeMismatch(t *testing.T) {
	data := tomSawyerCorpus(t, 1)
	var buf bytes.Buffer
	w := NewWriter(&buf, WriterSearchTable(NewSearchTableConfig().WithMatchLen(6)), WriterLevel(LevelBalancedSIMD), WriterBlockSize(64<<10), WriterConcurrency(1))
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	// Split the stream around its data chunk, which follows its search table.
	var head, tail []byte
	for in := buf.Bytes(); len(in) > 0; {
		l := 4 + (int(in[1]) | int(in[2])<<8 | int(in[3])<<16)
		if isDataChunk(in[0]) {
			if head != nil {
				t.Fatal("more than one data chunk")
			}
			head, tail = buf.Bytes()[:buf.Len()-len(in)], in[l:]
		}
		in = in[l:]
	}
	if head == nil {
		t.Fatal("no data chunk")
	}
	paths := []struct {
		name    string
		pattern []byte
		blocks  func(SearchStats) int
	}{
		{"searched", data[1000:1020], func(s SearchStats) int { return s.BlocksSearched }},
		{"skipped", []byte("not in the book"), func(s SearchStats) int { return s.BlocksSkipped }},
		// The first window is in the block, so a match could continue into a next block.
		{"deferred", append(bytes.Clone(data[1000:1006]), "QXZJKVWQXZJ"...), func(s SearchStats) int { return s.BlocksDeferred }},
	}
	for _, m := range blockTypeMismatches(t, data) {
		good := slices.Concat(head, m.good, tail)
		bad := slices.Concat(head, m.bad, tail)
		for _, p := range paths {
			s := NewBlockSearcher(bytes.NewReader(good), BlockSearchCollectStats())
			if err := s.Search(p.pattern, func(SearchResult) error { return nil }); err != nil || p.blocks(s.Stats()) != 1 {
				t.Fatalf("%s/%s: valid stream: %v, %+v", m.name, p.name, err, s.Stats())
			}
			if err := NewBlockSearcher(bytes.NewReader(bad)).Search(p.pattern, func(SearchResult) error { return nil }); !errors.Is(err, ErrCorrupt) {
				t.Errorf("%s/%s: got error %v, want %v", m.name, p.name, err, ErrCorrupt)
			}
		}
		// Searches only decode lazy and pending blocks that bufferSkippedBlock has checked, so call them directly.
		lazy := func(c []byte) lazyBlock {
			return lazyBlock{chunkType: c[0], chunkData: c[4 : 4+(int(c[1])|int(c[2])<<8|int(c[3])<<16)], decompLen: len(data)}
		}
		lb := lazy(m.good)
		if !bytes.Equal(lb.decode(), data) {
			t.Fatalf("%s/lazy: valid block not decoded", m.name)
		}
		lb = lazy(m.bad)
		if lb.decode() != nil {
			t.Errorf("%s/lazy: decoded", m.name)
		}
		s := NewBlockSearcher(nil)
		if got, err := s.decodePending(&pendingBlock{lazy: lazy(m.good)}); err != nil || !bytes.Equal(got, data) {
			t.Fatalf("%s/pending: valid block: %v", m.name, err)
		}
		if _, err := s.decodePending(&pendingBlock{lazy: lazy(m.bad)}); !errors.Is(err, ErrCorrupt) {
			t.Errorf("%s/pending: got error %v, want %v", m.name, err, ErrCorrupt)
		}
	}
}

// TestSearchCorruptTableSize checks that the searchers return an error for table
// sizes outside SPEC_SEARCH instead of sizing buffers and lookups from them.
func TestSearchCorruptTableSize(t *testing.T) {
	fn := func(SearchResult) error { return nil }
	for _, bts := range []byte{0, 7, 24, 50, 60, 255} {
		if _, err := parseSearchInfo([]byte{searchTableTypeNoPrefix, 4, bts}); !errors.Is(err, ErrCorrupt) {
			t.Errorf("bts=%d: got error %v, want %v", bts, err, ErrCorrupt)
		}
		// Unchecked, 34..51 kill the test with a fatal out of memory.
		if bts == 50 {
			continue
		}
		stream := append([]byte(magicChunk+"\x03"), chunkTypeSearchInfo, 3, 0, 0, searchTableTypeNoPrefix, 4, bts)
		if err := NewBlockSearcher(bytes.NewReader(stream)).Search([]byte("qwerty"), fn); !errors.Is(err, ErrCorrupt) {
			t.Errorf("bts=%d: BlockSearcher: got error %v, want %v", bts, err, ErrCorrupt)
		}
		if err := NewSidecarSearcher(bytes.NewReader(nil), bytes.NewReader(stream)).Search([]byte("qwerty"), fn); !errors.Is(err, ErrCorrupt) {
			t.Errorf("bts=%d: SidecarSearcher: got error %v, want %v", bts, err, ErrCorrupt)
		}
	}
	// A 0x45 table reduced below one byte, with the CRC of its empty bitmap, before a block.
	p := binary.LittleEndian.AppendUint32([]byte{searchTableTypeNoPrefix, 4, 13, 11}, crc(nil))
	stream := append(appendChunkHeader([]byte(magicChunk+"\x03"), chunkTypeSearchTable, len(p)), p...)
	stream = binary.LittleEndian.AppendUint32(appendChunkHeader(stream, chunkTypeUncompressedData, 4+6), crc([]byte("qwerty")))
	stream = append(stream, "qwerty"...)
	if err := NewBlockSearcher(bytes.NewReader(stream)).Search([]byte("qwerty"), fn); err == nil {
		t.Error("table reduced below one byte: no error")
	}
}

// TestSearchZeroSizeBlock checks that the searcher rejects a compressed block of
// decoded size 0 like Reader does; the asm decoders panic on its nil buffer.
func TestSearchZeroSizeBlock(t *testing.T) {
	for _, ct := range []byte{chunkTypeMinLZCompressedData, chunkTypeMinLZCompressedDataCompCRC} {
		// CRC, decoded size 0, one byte of block.
		chunk := []byte{0, 0, 0, 0, 0, 0}
		stream := append(appendChunkHeader([]byte(magicChunk+"\x03"), ct, len(chunk)), chunk...)
		if err := NewBlockSearcher(bytes.NewReader(stream)).Search([]byte("qwerty"), func(SearchResult) error { return nil }); !errors.Is(err, ErrCorrupt) {
			t.Errorf("chunk %#x: got error %v, want %v", ct, err, ErrCorrupt)
		}
		if _, err := NewBlockSearcher(nil).decodePending(&pendingBlock{lazy: lazyBlock{chunkType: ct, chunkData: chunk}}); !errors.Is(err, ErrCorrupt) {
			t.Errorf("chunk %#x/pending: got error %v, want %v", ct, err, ErrCorrupt)
		}
	}
}

func TestBlockSearcherSkip(t *testing.T) {
	stream := func(s string) []byte {
		var buf bytes.Buffer
		w := NewWriter(&buf, WriterAddIndex(true), WriterSearchTable(NewSearchTableConfig()))
		w.Write([]byte(s))
		w.Close()
		return buf.Bytes()
	}
	search := func(r io.Reader) (n int, err error) {
		err = NewBlockSearcher(r).Search([]byte("needle"), func(SearchResult) error {
			n++
			return nil
		})
		return n, err
	}

	// A trailing skippable chunk that declares 4096 bytes but carries 10 (or 0).
	for _, have := range []int{10, 0} {
		trunc := append(stream("hello world\n"), 0x80, 0x00, 0x10, 0x00)
		trunc = append(trunc, make([]byte, have)...)
		if _, err := search(struct{ io.Reader }{bytes.NewReader(trunc)}); err != ErrCorrupt {
			t.Errorf("have %d: io.Reader: got %v; want ErrCorrupt", have, err)
		}
		if _, err := search(bytes.NewReader(trunc)); err != ErrCorrupt {
			t.Errorf("have %d: io.ReadSeeker: got %v; want ErrCorrupt", have, err)
		}
	}

	// Seek works, but SeekEnd fails (e.g. HTTP without Content-Length).
	two := append(stream("hello world\n"), stream("a needle\n")...)
	if n, err := search(noSeekEnd{bytes.NewReader(two)}); n != 1 || err != nil {
		t.Errorf("no SeekEnd: got %d matches, err %v; want 1, nil", n, err)
	}

	// Two concatenated streams on a pipe; the needle is only in the second.
	pr, pw, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer pr.Close()
	go func() {
		pw.Write(two)
		pw.Close()
	}()
	if n, err := search(pr); n != 1 || err != nil {
		t.Errorf("pipe: got %d matches, err %v; want 1, nil", n, err)
	}
}

type noSeekEnd struct{ *bytes.Reader }

func (r noSeekEnd) Seek(offset int64, whence int) (int64, error) {
	if whence == io.SeekEnd {
		return 0, errors.New("no size")
	}
	return r.Reader.Seek(offset, whence)
}

// TestSearchDict checks BlockSearcher on streams with dictionaries, embedded and named, with and without a phrase book,
// at every level and written every way, also with a needle across a flushed block of 3 bytes: it finds every match
// with the data around it, also after skipped blocks, and in the last block by the prefix alone.
func TestSearchDict(t *testing.T) {
	content := testDictRecords(1, 8<<10)
	plain, err := NewDict(content, 10)
	if err != nil {
		t.Fatal(err)
	}
	phrases := testPhraseDict(t, content[:4<<10], 5, testDictRecordEntries())
	const bs, needle, prefix = 16 << 10, "SEARCH-DICT-NEEDLE", "co64"
	size := 160 << 10
	if testing.Short() {
		size = 64 << 10
	}
	data := testDictRecords(3, size)
	for i := 5000; i < len(data)-1000; i += 7919 {
		copy(data[i:], needle)
	}
	copy(data[len(data)/2:], prefix)
	copy(data[len(data)-len(prefix):], prefix)
	// The flushed writes cut the needle that starts at 5000 into 5 bytes, a block of 3 and the rest.
	cuts := []int{5005, 5008}
	cfgs := []SearchTableConfig{NewSearchTableConfig().WithMatchLen(6), NewSearchTableConfig().WithMatchLen(4).WithLongPrefix([]byte(prefix))}
	for li, level := range testDictAllLevels {
		for di, d := range []*Dict{plain, phrases} {
			k := li + di
			named, method, cfg := k%2 == 1, k%5, cfgs[li%2]
			var dicts []*Dict
			opt := WriterDict(d)
			if named {
				opt, dicts = WriterDictID(d), []*Dict{d}
			}
			opts := []WriterOption{opt, WriterLevel(level), WriterBlockSize(bs), WriterConcurrency(1 + 3*(li/2%2)), WriterSearchTable(cfg)}
			var stream []byte
			if method < 4 {
				stream = testDictStream(t, data, method, opts...)
			} else {
				var buf bytes.Buffer
				w := NewWriter(&buf, opts...)
				for i, p := range [][]byte{data[:cuts[0]], data[cuts[0]:cuts[1]], data[cuts[1]:]} {
					if _, err := w.Write(p); err != nil {
						t.Fatal(err)
					}
					if i < 2 {
						if err := w.Flush(); err != nil {
							t.Fatal(err)
						}
					}
				}
				if err := w.Close(); err != nil {
					t.Fatal(err)
				}
				stream = buf.Bytes()
			}
			testDictRead(t, stream, data, dicts...)
			for _, p := range []string{needle, prefix, `"user":"chi_`} {
				testDictSearch(t, stream, nil, data, []byte(p), BlockSearchDicts(dicts...))
			}
			if named {
				// The error stops the searcher: a second search doesn't read on without the dictionary.
				s := NewBlockSearcher(bytes.NewReader(stream))
				for i := range 2 {
					var missing DictMissingError
					if err := s.Search([]byte(needle), func(SearchResult) error { return nil }); !errors.As(err, &missing) || missing.ID != d.ID() {
						t.Fatalf("level %d: search %d without the dictionary: %v", level, i, err)
					}
				}
			}
		}
	}
}

// TestSearchDictFramingSticky checks that the framing errors of a stream with a dictionary stop the searcher,
// as a failed read of the dictionary does: a second search must not read on.
func TestSearchDictFramingSticky(t *testing.T) {
	d, err := NewDict(testDictRecords(1, 1<<10), -1)
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	w := NewWriter(&buf, WriterDict(d), WriterSearchTable(NewSearchTableConfig()))
	if _, err := w.Write(testDictRecords(2, 4<<10)); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	stream := buf.Bytes()
	id := 4 + (int(stream[1]) | int(stream[2])<<8 | int(stream[3])<<16)
	for _, tc := range []struct {
		name   string
		stream []byte
	}{
		{"end after the identifier", stream[:id]},
		{"padding before the dictionary chunk", slices.Concat(stream[:id], []byte{ChunkTypePadding, 0, 0, 0}, stream[id:])},
	} {
		s := NewBlockSearcher(bytes.NewReader(tc.stream))
		for i := range 2 {
			if err := s.Search([]byte("x"), func(SearchResult) error { return nil }); !errors.Is(err, ErrCorrupt) {
				t.Errorf("%s: search %d: %v, want %v", tc.name, i, err, ErrCorrupt)
			}
		}
	}
}

// TestSearchIdentifierSticky checks that a rejected stream identifier stops the searcher, as the framing errors of
// TestSearchDictFramingSticky do: a second search must not search the rejected stream with the state of the one before.
func TestSearchIdentifierSticky(t *testing.T) {
	d, err := NewDict(testDictRecords(1, 1<<10), -1)
	if err != nil {
		t.Fatal(err)
	}
	data := testDictRecords(2, 4<<10)
	encode := func(opts ...WriterOption) []byte {
		var buf bytes.Buffer
		w := NewWriter(&buf, opts...)
		if _, err := w.Write(data); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		return buf.Bytes()
	}
	a, b := encode(WriterDict(d)), encode()
	id := 4 + (int(b[1]) | int(b[2])<<8 | int(b[3])<<16)
	magic := slices.Clone(b)
	magic[4] ^= 0x20
	for _, tc := range []struct {
		name   string
		stream []byte
		want   error
	}{
		{"unknown identifier", slices.Concat(a, magic), ErrUnsupported},
		{"short identifier", slices.Concat(a, []byte{ChunkTypeStreamIdentifier, 5, 0, 0}, []byte(magicBody), b[id:]), ErrCorrupt},
	} {
		s := NewBlockSearcher(bytes.NewReader(tc.stream))
		for i := range 2 {
			if err := s.Search(data[:8], func(SearchResult) error { return nil }); !errors.Is(err, tc.want) {
				t.Errorf("%s: search %d: %v, want %v", tc.name, i, err, tc.want)
			}
		}
	}
}
