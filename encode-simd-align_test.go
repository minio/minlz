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
	"math/rand"
	"testing"
)

// TestAlignBlocked checks alignBlocked against the byte by byte model: each byte of the 32 byte load
// comes from its youngest store, and the load waits if that store doesn't start a multiple of 8 before it.
func TestAlignBlocked(t *testing.T) {
	model := func(src, s1, s0 int) bool {
		for p := src; p < src+32; p++ {
			switch {
			case s1 >= 0 && p >= s1 && p < s1+32:
				if (src-s1)&7 != 0 {
					return true
				}
			case s0 >= 0 && p >= s0 && p < s0+32:
				if (src-s0)&7 != 0 {
					return true
				}
			}
		}
		return false
	}
	const base = 200
	for s1 := base - 100; s1 <= base; s1++ {
		for _, s0 := range []int{-1, s1 - 1, s1 - 7, s1 - 8, s1 - 31, s1 - 32, s1 - 33, s1 - 64} {
			for src := base - 80; src < base; src++ {
				if got, want := alignBlocked(src, s1, s0), model(src, s1, s0); got != want {
					t.Fatalf("alignBlocked(%d, %d, %d) = %v, want %v", src, s1, s0, got, want)
				}
			}
		}
	}
}

// TestLevelSIMDDecodeSpeed checks that LevelSIMDDecodeSpeed moves near matches on text, round trips,
// and costs little size.
func TestLevelSIMDDecodeSpeed(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	text := genEncText(rng, 1<<20)
	for _, level := range []int{LevelBalancedSIMD, LevelSmallestSIMD} {
		for _, n := range []int{64 << 10, 1 << 20} {
			src := text[:n]
			plain, err := Encode(nil, src, level)
			if err != nil {
				t.Fatal(err)
			}
			fast, err := Encode(nil, src, level|LevelSIMDDecodeSpeed)
			if err != nil {
				t.Fatal(err)
			}
			if dec, err := Decode(nil, fast); err != nil || !bytes.Equal(dec, src) {
				t.Fatalf("level %d size %d: roundtrip mismatch (err=%v)", level, n, err)
			}
			if bytes.Equal(plain, fast) {
				t.Errorf("level %d size %d: LevelSIMDDecodeSpeed changed nothing", level, n)
			}
			if grow := float64(len(fast))/float64(len(plain)) - 1; grow > 0.02 {
				t.Errorf("level %d size %d: %d bytes, %.2f%% more than %d", level, n, len(fast), 100*grow, len(plain))
			}
		}
	}
}
