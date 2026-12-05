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

//go:build arm64 && !appengine && !noasm && gc && !purego

package minlz

import (
	"testing"

	"github.com/minio/minlz/internal/cpu"
	"github.com/minio/minlz/internal/pivco/kernel"
	"github.com/minio/minlz/internal/race"
)

// simdTiers runs f as a subtest for each SIMD block tier, with that tier forced.
// The neon tier runs the per-operation loops, and neon-batch the batched loops.
func simdTiers(t *testing.T, f func(t *testing.T)) {
	neon, batch := cpu.NEON, simdBatchNEON
	defer func() { cpu.NEON, simdBatchNEON = neon, batch }()
	for _, tier := range []struct {
		name        string
		neon, batch bool
		pv          kernel.Tier
	}{{"go", false, false, kernel.TierGeneric}, {"neon", true, false, kernel.TierNEON}, {"neon-batch", true, true, kernel.TierNEON}} {
		// The tests run on one goroutine, so under race the Go code and the batched loops are enough.
		if race.Enabled && tier.name == "neon" {
			continue
		}
		cpu.NEON, simdBatchNEON = tier.neon, tier.batch
		simdTier(t, tier.name, tier.pv, f)
	}
}
