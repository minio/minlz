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

// dictSink gets what the Go encoders do with a block, for the dictionary builder. Encoders without one check for one
// once for each entry, copy or stream that they emit, and do nothing more. Encoders with one take Go where they
// have assembly, which doesn't report. It holds what they did with one block: callers reset it before each.
type dictSink struct {
	// ents gets the number of each entry of the phrase book that the block copies, in block order.
	ents []uint16
	// copies, if set, gets each copy and repeat of the blocks of LevelBalanced with a phrase book, and of LevelSmallest,
	// in block order: its position in the block, before 0 for a copy from the content, its length, its offset,
	// and whether it repeats the offset of the operation before. A copy that the block writes in parts comes as one.
	copies func(pos, n, off int, repeat bool)
	// tables makes streams get the streams of SIMD blocks that put can code, for the table builder (see add).
	tables  bool
	streams []dictTableEnt
}

func (s *dictSink) reset() {
	s.ents, s.streams = s.ents[:0], s.streams[:0]
}

// entry adds entry idx to s, if set.
func (s *dictSink) entry(idx int) {
	if s != nil {
		s.ents = append(s.ents, uint16(idx))
	}
}

// copy gives the copy or repeat to s.copies, if s and it are set.
func (s *dictSink) copy(pos, n, off int, repeat bool) {
	if s != nil && s.copies != nil {
		s.copies(pos, n, off, repeat)
	}
}

// encodeSink is Encode with the Go encoders, which report to s.
func (d *Dict) encodeSink(dst, src []byte, level int, s *dictSink) ([]byte, error) {
	if isSIMDLevel(level) {
		return d.encodeSIMDSink(dst, src, level, s)
	}
	return d.encodeMinLZ(dst, src, level, s)
}

// dictStored reports whether the block b, of Encode or Dict.Encode, is stored, so it has no operations.
func dictStored(b []byte) bool {
	return len(b) < 2 || b[1] == 0
}
