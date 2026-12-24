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

//go:build amd64 && !(appengine || !gc || noasm || purego)

package minlz

import (
	"slices"
	"strings"
	"testing"
	"unsafe"

	"github.com/minio/minlz/internal/cpu"
	"github.com/minio/minlz/internal/pivco/kernel"
	"github.com/minio/minlz/internal/race"
)

// simdTiers runs f as a subtest for each SIMD block tier the CPU supports, with that tier forced.
// avx512esc forces the AVX-512 kernels for chunks with many escapes, and avx512 the others.
// The tiers ending in -run run the loops that check the room, and the others those that rely on Go for it.
func simdTiers(t *testing.T, f func(t *testing.T)) {
	avx2, avx512 := cpu.AVX2, cpu.AVX512
	run := simdUseRun
	defer func() { cpu.AVX2, cpu.AVX512, simdEscKernel, simdUseRun = avx2, avx512, 0, run }()
	for _, tier := range []struct {
		name         string
		avx2, avx512 bool
		pv           kernel.Tier
		esc          int
	}{
		{"go", false, false, kernel.TierGeneric, 0}, {"avx2", true, false, kernel.TierAVX2, 0},
		{"avx2-run", true, false, kernel.TierAVX2, 0},
		{"avx512", true, true, kernel.TierAVX512, 1}, {"avx512esc", true, true, kernel.TierAVX512, 2},
		{"avx512-run", true, true, kernel.TierAVX512, 1}, {"avx512esc-run", true, true, kernel.TierAVX512, 2},
	} {
		if tier.avx2 && !avx2 || tier.avx512 && !avx512 {
			continue
		}
		// The tests run on one goroutine, so under race the Go code and the widest kernels are enough.
		if race.Enabled && (tier.name == "avx2" || tier.name == "avx2-run" && avx512 || strings.HasPrefix(tier.name, "avx512") && tier.name != "avx512esc-run") {
			continue
		}
		cpu.AVX2, cpu.AVX512, simdEscKernel, simdUseRun = tier.avx2, tier.avx512, tier.esc, strings.HasSuffix(tier.name, "-run")
		simdTier(t, tier.name, tier.pv, f)
	}
}

// TestSIMDChunkLayout checks the simdChunk offsets that _generate/gen-simd-run.go mirrors.
func TestSIMDChunkLayout(t *testing.T) {
	var c simdChunk
	got := []uintptr{
		unsafe.Offsetof(c.tok), unsafe.Offsetof(c.ll), unsafe.Offsetof(c.offc), unsafe.Offsetof(c.esc), unsafe.Offsetof(c.raw),
		unsafe.Offsetof(c.cOut), unsafe.Offsetof(c.cLit), unsafe.Offsetof(c.cOff), unsafe.Offsetof(c.cEsc), unsafe.Offsetof(c.cLLEsc),
		unsafe.Offsetof(c.cSumLL), unsafe.Offsetof(c.cSumEsc), unsafe.Offsetof(c.cBits), unsafe.Offsetof(c.counted), unsafe.Offsetof(c.cut),
	}
	want := []uintptr{0, 24, 48, 72, 96, 160, 168, 176, 184, 192, 200, 208, 216, 224, 232}
	if !slices.Equal(got, want) {
		t.Errorf("simdChunk offsets %v, want %v; update _generate/gen-simd-run.go", got, want)
	}
}
