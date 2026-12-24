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

//go:build !(amd64 || arm64) || appengine || noasm || !gc || purego

package minlz

// simdCounts reports whether chunks are counted for loops that check them. Go code has none.
func simdCounts() bool { return false }

func simdCountTok(c *simdChunk)  {}
func simdCountLL(c *simdChunk)   {}
func simdCountOffc(c *simdChunk) {}
func simdCountEsc(c *simdChunk)  {}

func (c *simdChunk) runChecked(dst, lits []byte, st *[4]int) {}
