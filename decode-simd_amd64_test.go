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
	"testing"

	"github.com/minio/minlz/internal/cpu"
	"github.com/minio/minlz/internal/pivco/kernel"
	"github.com/minio/minlz/internal/race"
)

// simdTiers runs f as a subtest for each SIMD block tier the CPU supports, with that tier forced.
// avx512esc forces the AVX-512 kernels for chunks with many escapes, and avx512 the others.
func simdTiers(t *testing.T, f func(t *testing.T)) {
	avx2, avx512 := cpu.AVX2, cpu.AVX512
	defer func() { cpu.AVX2, cpu.AVX512, simdEscKernel = avx2, avx512, 0 }()
	for _, tier := range []struct {
		name         string
		avx2, avx512 bool
		pv           kernel.Tier
		esc          int
	}{
		{"go", false, false, kernel.TierGeneric, 0}, {"avx2", true, false, kernel.TierAVX2, 0},
		{"avx512", true, true, kernel.TierAVX512, 1}, {"avx512esc", true, true, kernel.TierAVX512, 2},
	} {
		if tier.avx2 && !avx2 || tier.avx512 && !avx512 {
			continue
		}
		// The tests run on one goroutine, so under race the Go code and the widest kernels are enough.
		if race.Enabled && (tier.name == "avx2" && avx512 || tier.name == "avx512") {
			continue
		}
		cpu.AVX2, cpu.AVX512, simdEscKernel = tier.avx2, tier.avx512, tier.esc
		simdTier(t, tier.name, tier.pv, f)
	}
}
