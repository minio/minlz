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

package main

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/minio/minlz"
	"github.com/minio/minlz/internal/race"
	"github.com/zeebo/xxh3"
)

// TestMain lets tests run the CLI in a child process, since exitErr exits.
func TestMain(m *testing.M) {
	if os.Getenv("MZ_TEST_RUN_MAIN") == "1" {
		// The tests only check that benchmarks run, not their speed.
		benchUnit = 5 * time.Millisecond
		main()
		os.Exit(0)
	}
	os.Exit(m.Run())
}

// TestSameFileOutput checks that an output naming the input, in any spelling,
// never truncates the input: mz either refuses or writes via a temp file.
func TestSameFileOutput(t *testing.T) {
	// Larger than the 2 x 1 MiB readahead at -cpu 1, so a truncated input loses data.
	data := bytes.Repeat([]byte("same file output test\n"), 1<<17)
	var buf bytes.Buffer
	w := minlz.NewWriter(&buf)
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	stream := buf.Bytes()
	block, err := minlz.Encode(nil, data, minlz.LevelBalanced)
	if err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name  string
		file  string // input, holding in
		in    []byte
		link  string // hard link to file, if set
		args  []string
		out   string   // decodes to data; empty when mz must refuse
		files []string // directory contents afterwards
	}{
		{"d-o", "x.mz", stream, "", []string{"d", "-q", "-o", "x.mz", "x.mz"}, "", []string{"x.mz"}},
		{"d-o-dot", "x.mz", stream, "", []string{"d", "-q", "-o", "./x.mz", "x.mz"}, "", []string{"x.mz"}},
		{"d-rm", "x.mz", stream, "", []string{"d", "-q", "-rm", "-o", "./x.mz", "x.mz"}, "", []string{"x.mz"}},
		{"d-hardlink", "x.mz", stream, "y", []string{"d", "-q", "-o", "y", "x.mz"}, "", []string{"x.mz", "y"}},
		{"d-block", "x.bin", block, "", []string{"d", "-q", "-block", "x.bin"}, "", []string{"x.bin"}},
		{"d-block-debug", "x.bin", block, "", []string{"d", "-q", "-block-debug", "x.bin"}, "", []string{"x.bin"}},
		{"c-block-rm", "x", data, "", []string{"c", "-q", "-block", "-rm", "-o", "./x", "x"}, "", []string{"x"}},
		{"c-sidecar", "x.mzs", data, "", []string{"c", "-q", "-search", "-search.sidecar", "-o", "x", "x.mzs"}, "", []string{"x.mzs"}},
		{"c-safe", "x", data, "", []string{"c", "-q", "-safe", "-o", "./x", "x"}, "", []string{"x"}},
		{"c-safe-recomp", "x.mz", stream, "", []string{"c", "-q", "-safe", "-recomp", "x.mz"}, "", []string{"x.mz"}},
		{"c-o-dot", "x", data, "", []string{"c", "-q", "-cpu", "1", "-o", "./x", "x"}, "x", []string{"x"}},
		{"c-hardlink", "x", data, "y", []string{"c", "-q", "-o", "y", "x"}, "y", []string{"x", "y"}},
		{"c-recomp-sidecar", "x.mz", stream, "", []string{"c", "-q", "-recomp", "-search", "-search.sidecar", "x.mz"}, "x.mz", []string{"x.mz", "x.mz.mzs"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, tc.file)
			if err := os.WriteFile(path, tc.in, 0o644); err != nil {
				t.Fatal(err)
			}
			if tc.link != "" {
				if err := os.Link(path, filepath.Join(dir, tc.link)); err != nil {
					t.Skip("hard links not supported:", err)
				}
			}
			output, err := runMZ(t, dir, "", tc.args...)
			if (err == nil) != (tc.out != "") {
				t.Fatalf("mz %v: got err %v, want refusal %v\n%s", tc.args, err, tc.out == "", output)
			}
			if tc.out != tc.file {
				if got, err := os.ReadFile(path); err != nil || !bytes.Equal(got, tc.in) {
					t.Errorf("input changed (read err %v)", err)
				}
			}
			if tc.out != "" {
				f, err := os.Open(filepath.Join(dir, tc.out))
				if err != nil {
					t.Fatal(err)
				}
				defer f.Close()
				if got, err := io.ReadAll(minlz.NewReader(f)); err != nil || !bytes.Equal(got, data) {
					t.Errorf("output does not decode to the input: %v", err)
				}
			}
			entries, err := os.ReadDir(dir)
			if err != nil {
				t.Fatal(err)
			}
			var names []string
			for _, e := range entries {
				names = append(names, e.Name())
			}
			if !slices.Equal(names, tc.files) {
				t.Errorf("directory has %v, want %v", names, tc.files)
			}
		})
	}
}

// TestReadOnlyInPlace checks that in-place output replaces a read-only input,
// which Windows refuses to rename over while Unix allows it.
func TestReadOnlyInPlace(t *testing.T) {
	data := bytes.Repeat([]byte("read-only in place test\n"), 1<<12)
	var buf bytes.Buffer
	w := minlz.NewWriter(&buf)
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	decStream := func(b []byte) ([]byte, error) {
		return io.ReadAll(minlz.NewReader(bytes.NewReader(b)))
	}
	cases := []struct {
		name string
		file string
		in   []byte
		link string // hard link to file, if set; must keep the old content read-only
		args []string
		dec  func([]byte) ([]byte, error)
	}{
		{"recomp", "x.mz", buf.Bytes(), "", []string{"c", "-q", "-recomp", "x.mz"}, decStream},
		{"recomp-link", "x.mz", buf.Bytes(), "y.mz", []string{"c", "-q", "-recomp", "x.mz"}, decStream},
		{"block", "x", data, "", []string{"c", "-q", "-block", "-o", "x", "x"}, func(b []byte) ([]byte, error) {
			return minlz.Decode(nil, b)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			names := []string{tc.file}
			if tc.link != "" {
				names = append(names, tc.link)
			}
			path := filepath.Join(dir, tc.file)
			if err := os.WriteFile(path, tc.in, 0o444); err != nil {
				t.Fatal(err)
			}
			// Windows can't delete a read-only file, so TempDir cleanup would fail.
			t.Cleanup(func() {
				for _, n := range names {
					os.Chmod(filepath.Join(dir, n), 0o644)
				}
			})
			if tc.link != "" {
				if err := os.Link(path, filepath.Join(dir, tc.link)); err != nil {
					t.Skip("hard links not supported:", err)
				}
			}
			output, err := runMZ(t, dir, "", tc.args...)
			// Windows can only replace a read-only file by clearing an attribute its links share.
			refuse := tc.link != "" && runtime.GOOS == "windows"
			if (err != nil) != refuse || refuse && !bytes.Contains(output, []byte("hard links")) {
				t.Fatalf("mz %v: got err %v, want refusal %v\n%s", tc.args, err, refuse, output)
			}
			for _, n := range names {
				st, err := os.Stat(filepath.Join(dir, n))
				if err != nil {
					t.Fatal(err)
				}
				if st.Mode().Perm()&0o200 != 0 {
					t.Errorf("%s mode %v, want read-only", n, st.Mode())
				}
			}
			if tc.link != "" {
				if got, err := os.ReadFile(filepath.Join(dir, tc.link)); err != nil || !bytes.Equal(got, tc.in) {
					t.Errorf("link changed (read err %v)", err)
				}
			}
			b, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if got, err := tc.dec(b); err != nil || !bytes.Equal(got, data) {
				t.Errorf("output does not decode to the input: %v", err)
			}
			if entries, err := os.ReadDir(dir); err != nil || len(entries) != len(names) {
				t.Errorf("directory has %d entries (err %v), want %v", len(entries), err, names)
			}
		})
	}
}

// TestInPlaceSymlink checks that in-place output through a symlink replaces the file that the link names,
// and the link stays a link.
func TestInPlaceSymlink(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlinks need privileges on Windows")
	}
	data := bytes.Repeat([]byte("in place through a link\n"), 1<<12)
	var buf bytes.Buffer
	w := minlz.NewWriter(&buf, minlz.WriterUncompressed())
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	decStream := func(b []byte) ([]byte, error) {
		return io.ReadAll(minlz.NewReader(bytes.NewReader(b)))
	}
	cases := []struct {
		name, file, link string
		in               []byte
		args             []string
		dec              func([]byte) ([]byte, error)
	}{
		{"recomp", "x.mz", "link.mz", buf.Bytes(), []string{"c", "-q", "-recomp", "link.mz"}, decStream},
		{"recomp-sidecar", "x.mz", "link.mz", buf.Bytes(), []string{"c", "-q", "-recomp", "-search", "-search.sidecar", "link.mz"}, decStream},
		{"stream", "x", "link", data, []string{"c", "-q", "-o", "link", "x"}, decStream},
		{"block", "x", "link", data, []string{"c", "-q", "-block", "-o", "link", "x"}, func(b []byte) ([]byte, error) {
			return minlz.Decode(nil, b)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, tc.file)
			if err := os.WriteFile(path, tc.in, 0o644); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(tc.file, filepath.Join(dir, tc.link)); err != nil {
				t.Skip("symlinks not supported:", err)
			}
			mzOK(t, dir, tc.args...)
			b, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if got, err := tc.dec(b); err != nil || !bytes.Equal(got, data) || bytes.Equal(b, tc.in) {
				t.Errorf("%s is not the output: %v", tc.file, err)
			}
			if st, err := os.Lstat(filepath.Join(dir, tc.link)); err != nil || st.Mode()&os.ModeSymlink == 0 {
				t.Errorf("%s is no longer a link: %v", tc.link, err)
			}
			want := 2
			if slices.Contains(tc.args, "-search.sidecar") {
				// The sidecar goes with the file that the output replaces.
				want = 3
				if _, err := os.Stat(path + minlzSidecarExt); err != nil {
					t.Error(err)
				}
			}
			if entries, err := os.ReadDir(dir); err != nil || len(entries) != want {
				t.Errorf("directory has %d entries (err %v), want %d", len(entries), err, want)
			}
			if want == 3 {
				// Searches through the link find the sidecar beside the file, and beside the link,
				// where versions before wrote it. mz sidecar build writes it beside the file too.
				mzOK(t, dir, "search", "-bail", "through", tc.link)
				side := filepath.Join(dir, tc.link+minlzSidecarExt)
				if err := os.Rename(path+minlzSidecarExt, side); err != nil {
					t.Fatal(err)
				}
				mzOK(t, dir, "search", "-bail", "through", tc.link)
				if err := os.Remove(side); err != nil {
					t.Fatal(err)
				}
				mzOK(t, dir, "sidecar", "build", tc.link)
				if _, err := os.Stat(path + minlzSidecarExt); err != nil {
					t.Error(err)
				}
			}
		})
	}
}

// TestOutputSafety checks -safe, -rm and the removal of partial outputs.
func TestOutputSafety(t *testing.T) {
	data := bytes.Repeat([]byte("output safety test\n"), 1<<16)
	var buf bytes.Buffer
	w := minlz.NewWriter(&buf)
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	stream := buf.Bytes()
	old := []byte("old")

	cases := []struct {
		name  string
		pre   map[string][]byte
		link  string // dangling symlink to "target", if set
		stdin string
		args  []string
		ok    bool
		out   string   // holds or decodes to data, if set
		files []string // directory contents afterwards
	}{
		{"c-safe", map[string][]byte{"x": data, "x.mz": old}, "", "", []string{"c", "-q", "-safe", "x"}, false, "", []string{"x", "x.mz"}},
		{"c-safe-block", map[string][]byte{"x": data, "x.mzb": old}, "", "", []string{"c", "-q", "-safe", "-block", "x"}, false, "", []string{"x", "x.mzb"}},
		{"c-safe-stdin", map[string][]byte{"x": data, "y": old}, "", "x", []string{"c", "-q", "-safe", "-o", "y", "-"}, false, "", []string{"x", "y"}},
		{"c-safe-sidecar", map[string][]byte{"x": data, "x.mz.mzs": old}, "", "", []string{"c", "-q", "-safe", "-search", "-search.sidecar", "x"}, false, "", []string{"x", "x.mz.mzs"}},
		{"c-safe-stdin-sidecar", map[string][]byte{"x": data, "y.mzs": old}, "", "x", []string{"c", "-q", "-safe", "-search", "-search.sidecar", "-o", "y", "-"}, false, "", []string{"x", "y.mzs"}},
		{"c-safe-link", map[string][]byte{"x": data}, "x.mz", "", []string{"c", "-q", "-safe", "x"}, false, "", []string{"x", "x.mz"}},
		{"d-safe", map[string][]byte{"x.mz": stream, "x": old}, "", "", []string{"d", "-q", "-safe", "x.mz"}, false, "", []string{"x", "x.mz"}},
		{"d-safe-stdin", map[string][]byte{"x.mz": stream, "y": old}, "", "x.mz", []string{"d", "-q", "-safe", "-o", "y", "-"}, false, "", []string{"x.mz", "y"}},
		{"d-safe-link", map[string][]byte{"x.mz": stream}, "x", "", []string{"d", "-q", "-safe", "x.mz"}, false, "", []string{"x", "x.mz"}},
		{"sidecar-build-safe", map[string][]byte{"x.mz": stream, "x.mz.mzs": old}, "", "", []string{"sidecar", "build", "-q", "-safe", "x.mz"}, false, "", []string{"x.mz", "x.mz.mzs"}},
		{"sidecar-extract-safe", map[string][]byte{"x.mz": stream, "y": old}, "", "", []string{"sidecar", "extract", "-q", "-safe", "-newstream", "y", "x.mz"}, false, "", []string{"x.mz", "y"}},
		{"c-rm-nodir", map[string][]byte{"x": data}, "", "", []string{"c", "-q", "-rm", "-o", "nodir/x.mz", "x"}, false, "", []string{"x"}},
		{"c-rm-block-nodir", map[string][]byte{"x": data}, "", "", []string{"c", "-q", "-rm", "-block", "-o", "nodir/x", "x"}, false, "", []string{"x"}},
		{"d-rm-nodir", map[string][]byte{"x.mz": stream}, "", "", []string{"d", "-q", "-rm", "-o", "nodir/x", "x.mz"}, false, "", []string{"x.mz"}},
		{"d-rm-offset", map[string][]byte{"x.mz": stream}, "", "", []string{"d", "-q", "-rm", "-offset", "60000", "x.mz"}, false, "", []string{"x.mz"}},
		{"d-rm-limit", map[string][]byte{"x.mz": stream}, "", "", []string{"d", "-q", "-rm", "-limit", "1000", "x.mz"}, false, "", []string{"x.mz"}},
		{"d-stdin-same", map[string][]byte{"x.mz": stream}, "", "x.mz", []string{"d", "-q", "-o", "x.mz", "-"}, false, "", []string{"x.mz"}},
		{"c-stdin-same", map[string][]byte{"x": data}, "", "x", []string{"c", "-q", "-o", "x", "-"}, false, "", []string{"x"}},
		{"c-stdin-same-sidecar", map[string][]byte{"x.mzs": data}, "", "x.mzs", []string{"c", "-q", "-search", "-search.sidecar", "-o", "x", "-"}, false, "", []string{"x.mzs"}},
		// The sidecar is named before the output creates the file the link names, so it isn't target.mzs, which stdin reads.
		{"c-stdin-link-sidecar", map[string][]byte{"target.mzs": data}, "y", "target.mzs", []string{"c", "-q", "-search", "-search.sidecar", "-o", "y", "-"}, true, "y", []string{"target", "target.mzs", "y", "y.mzs"}},
		// The sidecar describes the new stream, so it goes with that.
		{"sidecar-extract-newstream", map[string][]byte{"x.mz": stream}, "", "", []string{"sidecar", "extract", "-q", "-newstream", "y", "x.mz"}, true, "y", []string{"x.mz", "y", "y.mzs"}},
		// Benchmarks write no output.
		{"c-bench-stdin", map[string][]byte{"x": data, "y": old}, "", "x", []string{"c", "-q", "-bench", "1", "-o", "y", "-"}, false, "", []string{"x", "y"}},
		{"d-rm-corrupt", map[string][]byte{"x.mz": stream[:len(stream)/2]}, "", "", []string{"d", "-q", "-rm", "x.mz"}, false, "", []string{"x.mz"}},
		// Writes to /dev/full fail after the output is opened.
		{"c-rm-full", map[string][]byte{"x": data}, "", "", []string{"c", "-q", "-rm", "-o", "/dev/full", "x"}, false, "", []string{"x"}},
		{"d-rm-full", map[string][]byte{"x.mz": stream}, "", "", []string{"d", "-q", "-rm", "-o", "/dev/full", "x.mz"}, false, "", []string{"x.mz"}},
		{"c-rm-null", map[string][]byte{"x": data}, "", "", []string{"c", "-q", "-rm", "-o", os.DevNull, "x"}, true, "", nil},
		{"d-rm-null", map[string][]byte{"x.mz": stream}, "", "", []string{"d", "-q", "-rm", "-o", os.DevNull, "x.mz"}, true, "", nil},
		{"c-rm", map[string][]byte{"x": data}, "", "", []string{"c", "-q", "-rm", "x"}, true, "x.mz", []string{"x.mz"}},
		{"d-rm", map[string][]byte{"x.mz": stream}, "", "", []string{"d", "-q", "-rm", "x.mz"}, true, "x", []string{"x"}},
		{"c-block-inplace", map[string][]byte{"x": data}, "", "", []string{"c", "-q", "-block", "-o", "./x", "x"}, true, "x", []string{"x"}},
		// The sidecar can't be created, so the in-place temp file must be removed.
		{"c-inplace-fail", map[string][]byte{"x": data, "x.mzs/f": old}, "", "", []string{"c", "-q", "-search", "-search.sidecar", "-o", "./x", "x"}, false, "", []string{"x", "x.mzs"}},
		// A later input's failure must keep the outputs of earlier inputs.
		{"c-batch", map[string][]byte{"x": data, "y": data, "y.mz": old}, "", "", []string{"c", "-q", "-safe", "x", "y"}, false, "x.mz", []string{"x", "x.mz", "y", "y.mz"}},
		{"c-batch-block", map[string][]byte{"x": data, "y": data, "y.mzb": old}, "", "", []string{"c", "-q", "-safe", "-block", "x", "y"}, false, "x.mzb", []string{"x", "x.mzb", "y", "y.mzb"}},
		{"d-batch", map[string][]byte{"x.mz": stream, "y.mz": stream, "y": old}, "", "", []string{"d", "-q", "-safe", "x.mz", "y.mz"}, false, "x", []string{"x", "x.mz", "y", "y.mz"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			for name, b := range tc.pre {
				p := filepath.Join(dir, name)
				if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(p, b, 0o644); err != nil {
					t.Fatal(err)
				}
			}
			if slices.Contains(tc.args, "/dev/full") {
				if _, err := os.Stat("/dev/full"); err != nil {
					t.Skip("no /dev/full:", err)
				}
			}
			if tc.link != "" {
				if err := os.Symlink(filepath.Join(dir, "target"), filepath.Join(dir, tc.link)); err != nil {
					t.Skip("symlinks not supported:", err)
				}
			}
			output, err := runMZ(t, dir, tc.stdin, tc.args...)
			if (err == nil) != tc.ok {
				t.Fatalf("mz %v: got err %v, want success %v\n%s", tc.args, err, tc.ok, output)
			}
			if !tc.ok {
				for name, b := range tc.pre {
					if got, err := os.ReadFile(filepath.Join(dir, name)); err != nil || !bytes.Equal(got, b) {
						t.Errorf("%s changed (read err %v)", name, err)
					}
				}
			}
			if tc.out != "" {
				got, err := os.ReadFile(filepath.Join(dir, tc.out))
				switch {
				case err != nil, tc.args[0] == "d":
				case slices.Contains(tc.args, "-block"):
					got, err = minlz.Decode(nil, got)
				default:
					got, err = io.ReadAll(minlz.NewReader(bytes.NewReader(got)))
				}
				if err != nil || !bytes.Equal(got, data) {
					t.Errorf("%s does not hold the input: %v", tc.out, err)
				}
			}
			entries, err := os.ReadDir(dir)
			if err != nil {
				t.Fatal(err)
			}
			var names []string
			for _, e := range entries {
				names = append(names, e.Name())
			}
			if !slices.Equal(names, tc.files) {
				t.Errorf("directory has %v, want %v", names, tc.files)
			}
		})
	}
}

// TestOutputModes checks that outputs don't inherit set-ID or sticky bits from the input.
func TestOutputModes(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("no set-ID bits on Windows")
	}
	const special = os.ModeSetuid | os.ModeSetgid | os.ModeSticky
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "x"), bytes.Repeat([]byte("mode test\n"), 1000), 0o644); err != nil {
		t.Fatal(err)
	}
	// The in-place case runs last, as it replaces x.
	for _, tc := range []struct {
		in, out string
		args    []string
	}{
		{"x", "x.mz", []string{"c", "-q", "x"}},
		{"x", "x.mzb", []string{"c", "-q", "-block", "x"}},
		{"x", "x.mz.mzs", []string{"c", "-q", "-search", "-search.sidecar", "-o", "x.mz", "x"}},
		{"x.mz", "y", []string{"d", "-q", "-o", "y", "x.mz"}},
		{"x.mzb", "z", []string{"d", "-q", "-o", "z", "x.mzb"}},
		{"x", "x", []string{"c", "-q", "-o", "./x", "x"}},
	} {
		in := filepath.Join(dir, tc.in)
		if err := os.Chmod(in, 0o755|special); err != nil {
			// BSDs refuse the sticky bit on a file for a non-root user.
			t.Skip("cannot set special mode bits:", err)
		}
		if st, err := os.Stat(in); err != nil || st.Mode()&special == 0 {
			t.Skip("cannot set special mode bits:", err)
		}
		if output, err := runMZ(t, dir, "", tc.args...); err != nil {
			t.Fatalf("mz %v: %v\n%s", tc.args, err, output)
		}
		st, err := os.Stat(filepath.Join(dir, tc.out))
		if err != nil {
			t.Fatal(err)
		}
		if st.Mode()&special != 0 {
			t.Errorf("mz %v: %s has mode %v", tc.args, tc.out, st.Mode())
		}
	}
}

func TestSearchPrefixBytes(t *testing.T) {
	for _, tc := range []struct {
		literal, esc, want string
	}{
		{"", "", ""},
		{"::", "space, quote,nl,:,{", "\n \":{"},
		{"", "0x10-0x12,65,a,-,!--", "\x10\x11\x12!\"#$%&'()*+,-Aa"},
		{"", "NUL,Tab,cr,lf,apos,comma,backslash", "\x00\t\n\r',\\"},
		{"", "5,0X0A,255", "\x05\n\xff"},
		{"", "😀,é", "\x80\x98\x9f\xa9\xc3\xf0"},
		{"", "\xff", "\xff"},
	} {
		got, err := searchPrefixBytes(tc.literal, tc.esc)
		if err != nil || string(got) != tc.want {
			t.Errorf("%q, %q: got %q, %v; want %q", tc.literal, tc.esc, got, err, tc.want)
		}
	}
	for _, esc := range []string{"a,", "256", "0x100", "0x", "z-a", "é-ü", "-5", "ab", "nlx"} {
		if got, err := searchPrefixBytes("", esc); err == nil {
			t.Errorf("%q: got %q, want an error", esc, got)
		}
	}
}

func TestToSize(t *testing.T) {
	for in, want := range map[string]int64{"": 0, "0": 0, "100": 100, "64K": 64 << 10, "8mb": 8 << 20, "2GiB": 2 << 30,
		"8388607T": 8388607 << 40, "9223372036854775807B": math.MaxInt64} {
		if got, err := toSize(in); err != nil || got != want {
			t.Errorf("%q: got %d, %v; want %d", in, got, err, want)
		}
	}
	// Sizes that the suffix takes beyond int64 must not wrap around.
	for _, in := range []string{"8388608T", "9000000T", "16777216T", "9223372036854775807K", "-1", "1X"} {
		if got, err := toSize(in); err == nil {
			t.Errorf("%q: got %d, want an error", in, got)
		}
	}
}

// TestSearchPrefixesEsc checks that mz c and mz sidecar build use
// -search.prefixes.esc, by the table config mz search -v prints.
func TestSearchPrefixesEsc(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "x"), bytes.Repeat([]byte("prefix escape test: {\"a\": 1}\n"), 1000), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		build [][]string
		want  string
	}{
		// Repeats don't count towards the 8 bytes of a byte-prefix table.
		{[][]string{{"c", "-q", "-search", "-search.prefixes", "::::", "-search.prefixes.esc", "space,quote,.,:,[,{,nl", "-o", "x.mz", "x"}},
			`byte-prefix="\n \".:[{"`},
		{[][]string{{"c", "-q", "-o", "x.mz", "x"}, {"sidecar", "build", "-q", "-search.prefixes.esc", "nl,0x80-0x87", "x.mz"}},
			`mask-prefix="\n\x80\x81\x82\x83\x84\x85\x86\x87" (9 bytes)`},
	} {
		for _, args := range tc.build {
			if output, err := runMZ(t, dir, "", args...); err != nil {
				t.Fatalf("mz %v: %v\n%s", args, err, output)
			}
		}
		output, _ := runMZ(t, dir, "", "search", "-v", "-c", "test", "x.mz")
		if !bytes.Contains(output, []byte(tc.want)) {
			t.Errorf("mz %v: want %s in:\n%s", tc.build, tc.want, output)
		}
	}
}

// runMZ runs mz in dir, with stdin read from the file stdin if set.
func runMZ(t *testing.T, dir, stdin string, args ...string) ([]byte, error) {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(exe, args...)
	cmd.Dir = dir
	// Race builds sleep 1 s at exit to catch late races, which would take most of the time of these tests.
	// Races while mz runs are still reported.
	cmd.Env = append(os.Environ(), "MZ_TEST_RUN_MAIN=1", "GORACE="+os.Getenv("GORACE")+" atexit_sleep_ms=0")
	if stdin != "" {
		f, err := os.Open(filepath.Join(dir, stdin))
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		cmd.Stdin = f
	}
	output, err := cmd.CombinedOutput()
	if _, ok := err.(*exec.ExitError); err != nil && !ok {
		t.Fatal(err)
	}
	return output, err
}

// testDictRecords returns the JSON records seed to seed+n-1, which compress better with a dictionary of other records.
func testDictRecords(seed, n int) []byte {
	var b []byte
	for v := seed; v < seed+n; v++ {
		b = fmt.Appendf(b, `{"login":"user%d","id":%d,"type":"User","site_admin":%t,"name":"Some Name %d","bio":"text %d"}`+"\n",
			v, v*7919, v%3 == 0, v%17, v%5)
	}
	return b
}

// testDictStream returns data compressed as a stream with opts.
func testDictStream(t *testing.T, data []byte, opts ...minlz.WriterOption) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := minlz.NewWriter(&buf, opts...)
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// testWriteFiles writes files, by their names in dir, and the directories they are in.
func testWriteFiles(t *testing.T, dir string, files map[string][]byte) {
	t.Helper()
	for name, b := range files {
		p := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

// testFileIs fails unless the file name in dir holds want.
func testFileIs(t *testing.T, dir, name string, want []byte) {
	t.Helper()
	if got, err := os.ReadFile(filepath.Join(dir, name)); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("%s: got %d bytes (%v), want %d", name, len(got), err, len(want))
	}
}

// mzOK runs mz in dir, which must succeed, and returns its output.
func mzOK(t *testing.T, dir string, args ...string) []byte {
	t.Helper()
	out, err := runMZ(t, dir, "", args...)
	if err != nil {
		t.Fatalf("mz %v: %v\n%s", args, err, out)
	}
	return out
}

// mzFail runs mz in dir, which must exit with code 2, with want in its output.
func mzFail(t *testing.T, dir, want string, args ...string) {
	t.Helper()
	out, err := runMZ(t, dir, "", args...)
	var ee *exec.ExitError
	if !errors.As(err, &ee) || ee.ExitCode() != 2 || !bytes.Contains(out, []byte(want)) {
		t.Fatalf("mz %v: got %v, want exit code 2 and %q in:\n%s", args, err, want, out)
	}
}

// testCommentDate matches the first line of the comments of mz dict build and convert.
const testCommentDate = `^Made by mz v\S+ on \d{4}-\d\d-\d\d \d\d:\d\d UTC\n`

// testDictFile returns the dictionary in the file name in dir.
func testDictFile(t *testing.T, dir, name string) *minlz.Dict {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(dir, name))
	if err != nil {
		t.Fatal(err)
	}
	d, err := minlz.ParseDict(b)
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	return d
}

// testBare returns d without its comment, as streams include it.
func testBare(t *testing.T, d *minlz.Dict) []byte {
	t.Helper()
	bare, err := d.WithComment("")
	if err != nil {
		t.Fatal(err)
	}
	return bare.Bytes()
}

// testDictBuilt returns the dictionaries that the output of mz dict build reports for levels,
// which must be in dir as <id>.mzd.
func testDictBuilt(t *testing.T, dir string, out []byte, levels ...string) []*minlz.Dict {
	t.Helper()
	var dicts []*minlz.Dict
	for _, l := range levels {
		label := fmt.Sprintf("%-13sdictionary ", "Level "+l+":")
		i := bytes.Index(out, []byte(label))
		if i < 0 || i+len(label)+19 > len(out) {
			t.Fatalf("no level %s in:\n%s", l, out)
		}
		id := string(out[i+len(label):][:19])
		b, err := os.ReadFile(filepath.Join(dir, id+minlzDictExt))
		if err != nil {
			t.Fatal(err)
		}
		d, err := minlz.ParseDict(b)
		if err != nil || dictIDString(d.ID()) != id {
			t.Fatalf("level %s: dictionary %s: %v", l, id, err)
		}
		dicts = append(dicts, d)
	}
	return dicts
}

func TestDictBuild(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	files := map[string][]byte{}
	for i := range 20 {
		files[fmt.Sprintf("s%02d.json", i)] = testDictRecords(i*30, 30)
	}
	testWriteFiles(t, dir, files)

	// Each file is a sample, and each level gets the dictionary that suits it, named by its ID.
	// Levels that get the same dictionary share its file, as some of these do now.
	levels := []string{"xfast", "1", "ultra"}
	out := mzOK(t, dir, "dict", "build", "-size", "1K", "-level", strings.Join(levels, ","), "s*.json")
	dicts := testDictBuilt(t, dir, out, levels...)
	ids := map[uint64]int{}
	for i, d := range dicts {
		f, ok := ids[d.ID()]
		if !ok {
			ids[d.ID()] = i
		}
		want := fmt.Sprintf("dictionary %s, %d bytes\n  content:   %d bytes, stored in ", dictIDString(d.ID()), len(d.Bytes()), d.ContentSize())
		if ok {
			want = fmt.Sprintf("dictionary %s, the same as for level %s", dictIDString(d.ID()), levels[f])
		}
		if !bytes.Contains(out, []byte(fmt.Sprintf("%-13s%s", "Level "+levels[i]+":", want))) || d.ContentSize() == 0 || d.ContentSize() > 1024 {
			t.Errorf("level %s: want %q, content 1-1024 bytes, in:\n%s", levels[i], want, out)
		}
	}
	if names, err := filepath.Glob(filepath.Join(dir, "*"+minlzDictExt)); err != nil || len(names) != len(ids) {
		t.Errorf("%d dictionary files (%v), want %d", len(names), err, len(ids))
	}
	if !bytes.Contains(out, []byte("Samples:     20,")) || bytes.Contains(out, []byte("in stream:")) {
		t.Errorf("output:\n%s", out)
	}

	// Pieces of the files are spread over them within the budget, and any concurrency builds the same dictionary.
	out = mzOK(t, dir, "dict", "build", "-bs", "512", "-train", "16K", "-size", "4K", "-cpu", "1", "-o", "a.mzd", "s*.json")
	mzOK(t, dir, "dict", "build", "-q", "-bs", "512", "-train", "16K", "-size", "4K", "-cpu", "4", "-o", "b.mzd", "s*.json")
	// The comments may differ in the time.
	a := testDictFile(t, dir, "a.mzd")
	if !bytes.Equal(testBare(t, a), testBare(t, testDictFile(t, dir, "b.mzd"))) || a.ContentSize() == 0 || a.ContentSize() > 4096 {
		t.Fatalf("a.mzd: content of %d bytes, or b.mzd differs", a.ContentSize())
	}
	var n, size int
	if _, err := fmt.Sscanf(string(out), "Samples: %d, %d bytes.", &n, &size); err != nil || n < 30 || size > 16<<10 {
		t.Errorf("%d samples of %d bytes (%v):\n%s", n, size, err, out)
	}
	// The test samples compress better with the dictionary.
	if !bytes.Contains(out, []byte("with it (-")) {
		t.Errorf("output:\n%s", out)
	}
	// -whole tests on every piece of the files, and builds from those within -train.
	out = mzOK(t, dir, "dict", "build", "-whole", "-bs", "512", "-train", "16K", "-size", "4K", "-cpu", "4", "-o", "w.mzd", "s*.json")
	var pieces, total int
	for _, f := range files {
		pieces, total = pieces+(len(f)+511)/512, total+len(f)
	}
	if _, err := fmt.Sscanf(string(out), "Samples: %d, %d bytes, used for building.", &n, &size); err != nil || n < 30 || size > 16<<10 || n >= pieces {
		t.Errorf("%d samples of %d bytes (%v):\n%s", n, size, err, out)
	}
	if want := fmt.Sprintf("Tests: all %d samples, %d bytes\n", pieces, total); !bytes.Contains(out, []byte(want)) {
		t.Errorf("want %q in:\n%s", want, out)
	}

	mzFail(t, dir, "at least 2", "dict", "build", "-train", "3K", "s00.json", "s01.json")
	mzFail(t, dir, "-size", "dict", "build", "-size", "200K", "s*.json")
	mzFail(t, dir, "-size out of range", "dict", "build", "-size", "63", "s*.json")
	mzFail(t, dir, "-level", "dict", "build", "-level", "2,5", "s*.json")
	mzFail(t, dir, "-o takes one level", "dict", "build", "-level", "1,2", "-o", "c.mzd", "s*.json")

	// The smallest content size, and a stream with the dictionary.
	mzOK(t, dir, "dict", "build", "-size", "64", "-level", "1", "-o", "s64.mzd", "s*.json")
	if d := testDictFile(t, dir, "s64.mzd"); d.ContentSize() == 0 || d.ContentSize() > 64 {
		t.Errorf("-size 64: content of %d bytes", d.ContentSize())
	}
	mzOK(t, dir, "c", "-q", "-dict", "s64.mzd", "-o", "s64.mz", "s00.json")
	mzOK(t, dir, "d", "-q", "-o", "s64.out", "s64.mz")
	testFileIs(t, dir, "s64.out", files["s00.json"])
}

func TestDictBuildPhrases(t *testing.T) {
	t.Parallel()
	if strconv.IntSize == 32 {
		t.Skip("builds at Smallest hold 10 MiB of tables per candidate dictionary and worker, too much for 32 bits")
	}
	dir := t.TempDir()
	files := map[string][]byte{}
	for i := range 40 {
		files[fmt.Sprintf("s%02d.json", i)] = testDictRecords(i*30, 30)
	}
	testWriteFiles(t, dir, files)
	build := func(args ...string) ([]byte, *minlz.Dict) {
		t.Helper()
		out := mzOK(t, dir, append(append([]string{"dict", "build", "-size", "2K", "-o", "x.mzd"}, args...), "s*.json")...)
		b, err := os.ReadFile(filepath.Join(dir, "x.mzd"))
		if err != nil {
			t.Fatal(err)
		}
		d, err := minlz.ParseDict(b)
		if err != nil {
			t.Fatal(err)
		}
		return out, d
	}
	// phrases returns the number of phrases and their bytes in the dictionary that out reports.
	phrases := func(out []byte) (n, size int) {
		t.Helper()
		i := bytes.Index(out, []byte("  phrases:   "))
		if i < 0 {
			t.Fatalf("no phrases in:\n%s", out)
		}
		if bytes.HasPrefix(out[i:], []byte("  phrases:   none,")) {
			return 0, 0
		}
		if _, err := fmt.Sscanf(string(out[i:]), "  phrases:   %d phrases take %d bytes", &n, &size); err != nil {
			t.Fatalf("%v in:\n%s", err, out)
		}
		return n, size
	}

	// The classic levels from 1 up get a phrase book, and any concurrency builds the same dictionary.
	out, d := build("-classic", "-level", "2", "-cpu", "1")
	n, size := phrases(out)
	if i := d.Info(); n == 0 || i.PhraseEntries != n || size >= len(d.Bytes()) {
		t.Fatalf("%d phrases in %d bytes, dictionary %+v, in:\n%s", n, size, i, out)
	}
	if c := d.ContentSize(); c > 2048 || !bytes.Contains(out, []byte(fmt.Sprintf("dictionary %s, %d bytes\n  content:   %d bytes, stored in ", dictIDString(d.ID()), len(d.Bytes()), c))) {
		t.Errorf("output:\n%s", out)
	}
	_, d4 := build("-classic", "-level", "2", "-cpu", "4")
	if !bytes.Equal(testBare(t, d4), testBare(t, d)) {
		t.Error("-cpu 4 builds another dictionary than -cpu 1")
	}
	// A lower share keeps at least the phrases of a higher one.
	var most int
	trims := [][]string{{"-phrases.min", "0.0001%"}, {"-phrases.min", "1%"}, {"-phrases", "5"}, {"-phrases.size", "200"}, {"-effort", "1"}, {"-effort", "3"}}
	if race.Enabled {
		// Under race, the shares cover the workers; the other trims run without it.
		trims = trims[:2]
	}
	for _, args := range trims {
		out, d := build(append([]string{"-classic", "-level", "3"}, args...)...)
		k, s := phrases(out)
		if k == 0 || d.Info().PhraseEntries != k || args[1] == "1%" && k > most || args[0] == "-phrases" && k > 5 || args[0] == "-phrases.size" && s > 200 {
			t.Errorf("%v: %d phrases in %d bytes, in:\n%s", args, k, s, out)
		}
		most = max(most, k)
	}

	// Without a phrase book, the content is stored compressed, unlike the dictionaries of mz dict convert,
	// which have it as it is after 2 bytes.
	for _, args := range [][]string{{"-classic", "-level", "xfast"}, {"-classic", "-level", "2", "-phrases", "0"}} {
		out, d := build(args...)
		k, reported := 0, bytes.Contains(out, []byte("phrases:"))
		if reported {
			k, _ = phrases(out)
		}
		if d.Info().PhraseEntries != -1 || len(testBare(t, d)) >= 9+2+d.ContentSize() || k != 0 || reported == (args[len(args)-1] == "0") {
			t.Errorf("%v: dictionary of %d bytes, %+v, in:\n%s", args, len(d.Bytes()), d.Info(), out)
		}
	}
	// SuperFastSIMD takes entries, unlike SuperFast.
	if out, d := build("-level", "xfast"); d.Info().PhraseEntries <= 0 {
		t.Errorf("-level xfast: no phrase book, in:\n%s", out)
	}

	for _, tc := range []struct{ arg, val, want string }{
		{"-phrases", "65536", "-phrases out of range"},
		{"-phrases", "-1", "-phrases out of range"},
		{"-phrases.min", "0.1", "must be a percentage"},
		{"-phrases.min", "0%", "must be a percentage"},
		{"-phrases.min", "101%", "must be a percentage"},
		{"-phrases.size", "1X", "unknown size suffix"},
		{"-effort", "0", "-effort must be"},
		{"-effort", "4", "-effort must be"},
	} {
		mzFail(t, dir, tc.want, "dict", "build", tc.arg, tc.val, "s*.json")
	}
}

// TestDictBuildDirs checks that a directory stands for the files below it, and that the files are sorted, so that it,
// its entries in any order and ** build the same dictionary, and that ** takes no file twice.
func TestDictBuildDirs(t *testing.T) {
	dir := t.TempDir()
	files := map[string][]byte{}
	for i, name := range []string{"s/a/1.json", "s/a/b/2.json", "s/c/3.json", "s/4.txt"} {
		files[name] = testDictRecords(1000*i, 40)
	}
	testWriteFiles(t, dir, files)
	if err := os.Mkdir(filepath.Join(dir, "empty"), 0o755); err != nil {
		t.Fatal(err)
	}
	re := regexp.MustCompile(`Level 1:\s+dictionary (\S+),`)
	id := ""
	for _, c := range []struct {
		args    []string
		samples int
	}{{[]string{"s"}, 4}, {[]string{"s", "./s/4.txt"}, 4}, {[]string{"s/*"}, 4}, {[]string{"s/**"}, 4}, {[]string{"s/c", "s/4.txt", "s/a"}, 4}, {[]string{"s/a", "s/c"}, 3}, {[]string{"s/**/*.json"}, 3}} {
		out := mzOK(t, dir, append([]string{"dict", "build", "-level", "1", "-size", "4K"}, c.args...)...)
		m := re.FindSubmatch(out)
		if !bytes.Contains(out, fmt.Appendf(nil, "Samples:     %d,", c.samples)) || m == nil {
			t.Fatalf("%v: want %d samples in:\n%s", c.args, c.samples, out)
		}
		if c.samples == 4 && id != "" && string(m[1]) != id {
			t.Errorf("%v: dictionary %s, want %s", c.args, m[1], id)
		}
		if c.samples == 4 {
			id = string(m[1])
		}
	}
	mzFail(t, dir, "no files in empty", "dict", "build", "empty")
	// A dictionary isn't written over an input of the same name, here an empty one, which leaves the dictionary the same.
	name := id + minlzDictExt
	testWriteFiles(t, dir, map[string][]byte{name: nil})
	mzFail(t, dir, fmt.Sprintf("output %q would overwrite an input", name), "dict", "build", "-level", "1", "-size", "4K", "s", name)
	testFileIs(t, dir, name, nil)
	mzFail(t, dir, "would overwrite an input", "dict", "build", "-o", filepath.Join("s", "4.txt"), "s")

	// A link to a directory stands for the files below the directory.
	if err := os.Symlink("s", filepath.Join(dir, "link")); err != nil {
		t.Skip("symlinks not supported:", err)
	}
	out := mzOK(t, dir, "dict", "build", "-level", "1", "-size", "4K", "-o", "link.mzd", "link")
	if m := re.FindSubmatch(out); !bytes.Contains(out, []byte("Samples:     4,")) || m == nil || string(m[1]) != id {
		t.Errorf("want 4 samples and dictionary %s in:\n%s", id, out)
	}
}

func TestDictBuildStream(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	data := testDictRecords(0, 3000)
	testWriteFiles(t, dir, map[string][]byte{"x.json": data})
	// One file is a stream with blocks of -bs minus the content. These are shorter than the samples of block starts,
	// so the samples are whole blocks, and a quarter of them, spread over the file, are the test samples.
	const block = 64<<10 - 4<<10
	blocks := (len(data) + block - 1) / block
	out := mzOK(t, dir, "dict", "build", "-bs", "64K", "-size", "4K", "-level", "1,2", "-cpu", "4", "x.json")
	test := blocks - blocks*3/4
	for _, want := range []string{
		fmt.Sprintf("Stream:      %d blocks of %d bytes\n", blocks, block),
		fmt.Sprintf("Samples:     the first %d bytes of %d blocks, %d bytes. Test samples: %d, %d bytes, not used for building\n",
			block, blocks, len(data), test, test*block),
	} {
		if !bytes.Contains(out, []byte(want)) {
			t.Errorf("want %q in:\n%s", want, out)
		}
	}
	for _, d := range testDictBuilt(t, dir, out, "1", "2") {
		want := fmt.Sprintf("in stream: the dictionary takes %d bytes in a stream that includes it", 4+len(testBare(t, d)))
		if d.ContentSize() == 0 || d.ContentSize() > 4096 || !bytes.Contains(out, []byte(want)) {
			t.Errorf("content of %d bytes, want %q in:\n%s", d.ContentSize(), want, out)
		}
	}

	// A stream needs 2 blocks, and 4 for a reliable result.
	mzFail(t, dir, "too small for 2 blocks", "dict", "build", "x.json")
	mzFail(t, dir, "-bs out of range", "dict", "build", "-bs", "4K", "-size", "4K", "x.json")
	// Blocks smaller than mz c takes.
	mzFail(t, dir, "-bs out of range", "dict", "build", "-bs", "2K", "-size", "64", "-effort", "1", "x.json")
	out = mzOK(t, dir, "dict", "build", "-bs", "128K", "-size", "4K", "-o", "w.mzd", "x.json")
	if !bytes.Contains(out, []byte("has only 3 blocks of 126976 bytes, so the result is noisy")) {
		t.Errorf("no warning in:\n%s", out)
	}
	// -whole builds from all blocks and tests on the whole file, which no number of blocks makes noisy.
	out = mzOK(t, dir, "dict", "build", "-bs", "128K", "-size", "4K", "-whole", "-o", "w.mzd", "x.json")
	d := testDictFile(t, dir, "w.mzd")
	// The in-stream line adds the dictionary to the blocks of the input line.
	var without, with int64
	if i := bytes.Index(out, []byte("  input:     ")); i < 0 {
		t.Fatalf("no input line in:\n%s", out)
	} else if _, err := fmt.Sscanf(string(out[i:]), "  input:     compressed to %d bytes without the dictionary, %d bytes with it", &without, &with); err != nil {
		t.Fatalf("%v in:\n%s", err, out)
	}
	n := int64(4 + len(testBare(t, d)))
	for _, want := range []string{
		fmt.Sprintf("Samples:     the first 126976 bytes of 3 blocks, %d bytes, all used for building. Tests: the whole file\n", len(data)),
		fmt.Sprintf("  in stream: the dictionary takes %d bytes in a stream that includes it (mz c -dict): %d bytes with the blocks above, %+.1f%% against the blocks without it\n",
			n, with+n, float64(with+n-without)*100/float64(without)),
	} {
		if !bytes.Contains(out, []byte(want)) || bytes.Contains(out, []byte("noisy")) {
			t.Errorf("want %q, no warning, in:\n%s", want, out)
		}
	}
	if c := d.Comment(); !strings.Contains(c, "-whole=true") || !strings.Contains(c, "tested on the whole file") || !strings.Contains(c, "the file compresses to") {
		t.Errorf("comment:\n%s", c)
	}

	// Samples are the first 1 MiB of blocks: of all 4 blocks by default, and of as many as -train holds.
	const bigBlock = 2<<20 - 4<<10
	big := testDictRecords(0, 60000)
	if (len(big)+bigBlock-1)/bigBlock != 4 {
		t.Fatalf("%d bytes are not 4 blocks", len(big))
	}
	testWriteFiles(t, dir, map[string][]byte{"big.json": big})
	for _, tc := range []struct {
		args []string
		want string
	}{
		{nil, "Samples:     the first 1048576 bytes of 4 blocks, "},
		{[]string{"-train", "2M"}, "Samples:     the first 1048576 bytes of 2 blocks, "},
	} {
		// Under race, the build of 2 blocks covers the workers; the build of 4 runs without it.
		if race.Enabled && tc.args == nil {
			continue
		}
		out := mzOK(t, dir, slices.Concat([]string{"dict", "build", "-bs", "2M", "-size", "4K", "-cpu", "4", "-o", "b.mzd"}, tc.args, []string{"big.json"})...)
		if !bytes.Contains(out, []byte(tc.want)) {
			t.Errorf("%v: want %q in:\n%s", tc.args, tc.want, out)
		}
	}
}

func TestDictSamples(t *testing.T) {
	// Each 4-byte word holds its offset, so a sample shows where it starts.
	file := make([]byte, 10300)
	for i := 0; i+4 <= len(file); i += 4 {
		binary.LittleEndian.PutUint32(file[i:], uint32(i))
	}
	dir := t.TempDir()
	testWriteFiles(t, dir, map[string][]byte{"f": file, "g": file[:3000]})
	// Pieces of 1000 bytes of both files, the last of f of 300, spread evenly within a budget of 4000 bytes.
	// They are read in the order of the pieces, after one another in one buffer.
	files := []string{filepath.Join(dir, "f"), filepath.Join(dir, "g")}
	samples := readSamples(files, dictPieces(files, 1000, 4000, 0))
	want := []int{3000, 6000, 9000, 2000}
	if len(samples) != len(want) {
		t.Fatalf("%d samples, want %d", len(samples), len(want))
	}
	for i, s := range samples {
		if off := want[i]; !bytes.Equal(s, file[off:off+1000]) {
			t.Errorf("sample %d starts at %d with %d bytes, want %d", i, binary.LittleEndian.Uint32(s), len(s), off)
		}
		if i > 0 && &samples[i-1][:len(samples[i-1])+1][len(samples[i-1])] != &s[0] {
			t.Errorf("sample %d doesn't follow sample %d in memory", i, i-1)
		}
	}
	// Whole files are samples, spread evenly too.
	if samples := readSamples(files, dictPieces(files, 0, 3000, 1<<20)); len(samples) != 1 || !bytes.Equal(samples[0], file[:3000]) {
		t.Errorf("%d whole files", len(samples))
	}
	// Without a piece size, files larger than the largest sample are cut into pieces of it.
	samples = readSamples(files, dictPieces(files, 0, 1<<20, 4000))
	if len(samples) != 4 || !bytes.Equal(samples[0], file[:4000]) || !bytes.Equal(samples[2], file[8000:]) || !bytes.Equal(samples[3], file[:3000]) {
		t.Errorf("%d samples of files cut at the largest sample", len(samples))
	}
	// Spread evenly, small files come before the budget's share allows them, and the large one doesn't fit,
	// so the pieces that fit are taken, in their order.
	testWriteFiles(t, dir, map[string][]byte{"a": file[:4096], "b": file[:4096], "c": make([]byte, 64<<10)})
	uneven := []string{filepath.Join(dir, "a"), filepath.Join(dir, "b"), filepath.Join(dir, "c")}
	if p := dictPieces(uneven, 0, 8192, 1<<20); !slices.Equal(p, []samplePiece{{0, 0, 4096}, {1, 0, 4096}}) {
		t.Errorf("pieces of uneven files: %v", p)
	}
	// A file named twice, in two spellings, gets the same place whatever the order of the names.
	t.Chdir(dir)
	if x, y := sampleFiles([]string{uneven[1], "b", "a"}), sampleFiles([]string{"b", uneven[1], "a"}); !slices.Equal(x, y) {
		t.Errorf("sample files depend on the order of the names: %v and %v", x, y)
	}
}

func TestDictBuildTables(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	testWriteFiles(t, dir, map[string][]byte{"x.json": testDictRecords(0, 20000)})
	build := func(args ...string) ([]byte, int) {
		t.Helper()
		out := mzOK(t, dir, slices.Concat([]string{"dict", "build", "-bs", "20K", "-size", "4K", "-cpu", "4", "-o", "x.mzd"}, args, []string{"x.json"})...)
		b, err := os.ReadFile(filepath.Join(dir, "x.mzd"))
		if err != nil {
			t.Fatal(err)
		}
		d, err := minlz.ParseDict(b)
		if err != nil {
			t.Fatal(err)
		}
		n := 0
		for _, k := range d.Info().Tables {
			n += k
		}
		return out, n
	}
	// SIMD blocks of 16 KiB take tables of the dictionary.
	out, n := build("-level", "1")
	if want := fmt.Sprintf("  tables:    %d tables take ", n); n < 2 || !bytes.Contains(out, []byte(want)) {
		t.Errorf("%d tables, want %q in:\n%s", n, want, out)
	}
	if race.Enabled {
		// The build above covers the workers; the builds without tables run without the race detector.
		return
	}
	// None without -tables, and none at the classic levels, where the output says nothing of them.
	for _, args := range [][]string{{"-level", "1", "-tables", "0"}, {"-level", "1", "-classic"}} {
		if out, n := build(args...); n != 0 || bytes.Contains(out, []byte("tables:")) {
			t.Errorf("%v: %d tables in:\n%s", args, n, out)
		}
	}
	mzFail(t, dir, "-tables out of range", "dict", "build", "-tables", "5", "x.json")
}

func TestDictInfo(t *testing.T) {
	content := []byte("info test content")
	// Repeat position 3, and a phrase book of "ab" and "cde" stored as it is.
	book := []byte{2, 0, 2, 3, 'a', 'b', 'c', 'd', 'e'}
	body := append([]byte{1 | 4, 3, byte(2 + len(book)), 0, 0}, book...)
	body = append(append(body, 0, 0), content...)
	phrased := append(binary.LittleEndian.AppendUint64(nil, xxh3.Hash(body)), body...)
	plain, err := minlz.NewDict(content, -1)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	// A line of the comment with a control character shows quoted.
	commented, err := plain.WithComment("first line\nsecond\x1b[31mline\n")
	if err != nil {
		t.Fatal(err)
	}
	testWriteFiles(t, dir, map[string][]byte{"p.mzd": phrased, "c.mzd": commented.Bytes(), "bad.mzd": append(slices.Clone(phrased), 0)})
	out := mzOK(t, dir, "dict", "info", "p.mzd", "c.mzd")
	for _, want := range []string{
		fmt.Sprintf("p.mzd:\n  ID:           %s\n  Size:         %d bytes\n  Content:      17 bytes\n  Repeat:       3\n"+
			"  Tables:       none\n  Phrase book:  2 phrases, 5 bytes\n  Comment:      none\n  Valid:        yes\n", dictIDString(binary.LittleEndian.Uint64(phrased)), len(phrased)),
		fmt.Sprintf("c.mzd:\n  ID:           %s\n  Size:         %d bytes\n  Content:      17 bytes\n  Repeat:       none\n"+
			"  Tables:       none\n  Phrase book:  none\n  Comment:      first line\n"+`                "second\x1b[31mline"`+"\n  Valid:        yes\n",
			dictIDString(plain.ID()), len(commented.Bytes())),
	} {
		if !bytes.Contains(out, []byte(want)) {
			t.Errorf("want:\n%s\nin:\n%s", want, out)
		}
	}
	mzFail(t, dir, fmt.Sprintf("bad.mzd:\n  ID:           %s\n  Size:         %d bytes\n  Valid:        no, minlz: corrupt input",
		dictIDString(binary.LittleEndian.Uint64(phrased)), len(phrased)+1), "dict", "info", "c.mzd", "bad.mzd")
	// A file larger than any dictionary is not one either, and the files after it are still shown.
	testWriteFiles(t, dir, map[string][]byte{"big.mzd": make([]byte, maxDictFile+1)})
	mzFail(t, dir, fmt.Sprintf("big.mzd:\n  Valid:        no, big.mzd holds more than %d bytes\nc.mzd:\n", maxDictFile), "dict", "info", "big.mzd", "c.mzd")
}

// TestDictComment checks the comment that mz dict build writes, and mz dict comment, which shows and changes
// comments in place without changing the ID, also in a read-only file.
func TestDictComment(t *testing.T) {
	dir := t.TempDir()
	files := map[string][]byte{"x": testDictRecords(1000, 50), "ex/f": nil, "parts/f": nil}
	for i := range 20 {
		files[fmt.Sprintf("s%02d.json", i)] = testDictRecords(i*30, 30)
	}
	testWriteFiles(t, dir, files)
	mzFail(t, dir, "at most 16384 bytes", "dict", "build", "-comment", strings.Repeat("x", 16385), "s*.json")
	out := mzOK(t, dir, "dict", "build", "-size", "1K", "-level", "2", "-phrases", "100", "-cpu", "2", "-comment", "for the tests", "s*.json")
	d := testDictBuilt(t, dir, out, "2")[0]
	var without, with int
	if i := bytes.Index(out, []byte("  test:      ")); i < 0 {
		t.Fatalf("no test in:\n%s", out)
	} else if _, err := fmt.Sscanf(string(out[i:]), "  test:      compressed to %d bytes without the dictionary, %d bytes with it", &without, &with); err != nil {
		t.Fatal(err)
	}
	want := regexp.MustCompile(testCommentDate + regexp.QuoteMeta("mz dict build -level=2 -phrases=100 -size=1K\nInput: 20 files: s*.json\nSamples: 20 (") +
		`\d+ bytes\), \d+ of them test samples, not used for building\n` +
		regexp.QuoteMeta(fmt.Sprintf("Level 2: the test samples compress to %d bytes, ", with)) + `[-+]\d+\.\d% ` +
		regexp.QuoteMeta(fmt.Sprintf("against %d without the dictionary\nfor the tests", without)) + "$")
	if !want.MatchString(d.Comment()) {
		t.Fatalf("comment:\n%s", d.Comment())
	}

	name := dictFileName(d.ID())
	if out := mzOK(t, dir, "dict", "comment", name); string(out) != d.Comment()+"\n" {
		t.Fatalf("shows:\n%s", out)
	}
	check := func(want string) {
		t.Helper()
		c := testDictFile(t, dir, name)
		if c.ID() != d.ID() || c.Comment() != want || !bytes.Equal(testBare(t, c), testBare(t, d)) {
			t.Fatalf("comment %q, want %q", c.Comment(), want)
		}
	}
	mzOK(t, dir, "dict", "comment", "-add", "line", name)
	check(d.Comment() + "\nline")
	mzOK(t, dir, "dict", "comment", "-set", "only é", name)
	check("only é")
	if out := mzOK(t, dir, "dict", "info", "-save", "parts", name); !bytes.Contains(out, []byte("  Comment:      only é\n")) {
		t.Errorf("info:\n%s", out)
	}
	testFileIs(t, dir, filepath.Join("parts", dictIDString(d.ID())+".comment.txt"), []byte("only é"))
	p := filepath.Join(dir, name)
	if err := os.Chmod(p, 0o444); err != nil {
		t.Fatal(err)
	}
	mzOK(t, dir, "dict", "comment", "-clear", name)
	check("")
	if st, err := os.Stat(p); err != nil || st.Mode().Perm()&0o200 != 0 {
		t.Errorf("mode %v: %v", st.Mode(), err)
	}
	if err := os.Chmod(p, 0o644); err != nil {
		t.Fatal(err)
	}
	if out := mzOK(t, dir, "dict", "comment", name); len(out) != 0 {
		t.Errorf("shows %q without a comment", out)
	}
	// Saving the parts without a comment removes the comment saved before, and fails if it can't.
	saved := filepath.Join("parts", dictIDString(d.ID())+".comment.txt")
	mzOK(t, dir, "dict", "info", "-save", "parts", name)
	if _, err := os.Stat(filepath.Join(dir, saved)); !os.IsNotExist(err) {
		t.Errorf("%s: %v", saved, err)
	}
	testWriteFiles(t, dir, map[string][]byte{filepath.Join(saved, "f"): nil})
	mzFail(t, dir, "remove "+saved, "dict", "info", "-save", "parts", name)
	// Nor is an empty directory there removed.
	if err := os.Remove(filepath.Join(dir, saved, "f")); err != nil {
		t.Fatal(err)
	}
	mzFail(t, dir, "remove "+saved, "dict", "info", "-save", "parts", name)
	if st, err := os.Stat(filepath.Join(dir, saved)); err != nil || !st.IsDir() {
		t.Errorf("%s: %v", saved, err)
	}
	if tmp, _ := filepath.Glob(filepath.Join(dir, ".tmp-*")); tmp != nil {
		t.Errorf("left %v", tmp)
	}
	mzFail(t, dir, "give one of", "dict", "comment", "-set", "x", "-clear", name)
	mzFail(t, dir, "at most 16384 bytes", "dict", "comment", "-set", strings.Repeat("x", 16385), name)
	// Lines with control characters are shown quoted.
	mzOK(t, dir, "dict", "comment", "-set", "a\x1b]0;title\a\nok", name)
	if out := mzOK(t, dir, "dict", "comment", name); string(out) != `"a\x1b]0;title\a"`+"\nok\n" {
		t.Errorf("shows %q", out)
	}
	// Through a link, the file that it names gets the comment, and the link stays a link.
	t.Run("symlink", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("symlinks need privileges on Windows")
		}
		link := filepath.Join(dir, "current.mzd")
		if err := os.Symlink(name, link); err != nil {
			t.Skip("symlinks not supported:", err)
		}
		mzOK(t, dir, "dict", "comment", "-set", "linked", "current.mzd")
		if c := testDictFile(t, dir, name); c.ID() != d.ID() || c.Comment() != "linked" {
			t.Errorf("comment %q", c.Comment())
		}
		if st, err := os.Lstat(link); err != nil || st.Mode()&os.ModeSymlink == 0 {
			t.Errorf("%s is no longer a link: %v", link, err)
		}
	})

	// Streams include the dictionary without its comment, and extracting keeps a file that holds it.
	mzOK(t, dir, "dict", "comment", "-set", "again", name)
	mzOK(t, dir, "c", "-q", "-dict", name, "-o", "x.mz", "x")
	mzOK(t, dir, "dict", "extract", "-q", "-o", "ex", "x.mz")
	testFileIs(t, dir, filepath.Join("ex", name), testBare(t, d))
	mzOK(t, dir, "dict", "extract", "-q", "x.mz")
	check("again")

	// -phrases.anylevel shapes the dictionary, so the comment records it. When what mz adds makes the comment
	// too long, the comment holds the text of -comment alone.
	build := []string{"dict", "build", "-size", "1K", "-level", "2", "-phrases", "100", "-cpu", "2", "-phrases.anylevel", "-o", "a.mzd"}
	mzOK(t, dir, append(build, "s*.json")...)
	if c := testDictFile(t, dir, "a.mzd").Comment(); !strings.Contains(c, "mz dict build -level=2 -phrases=100 -phrases.anylevel=true -size=1K\n") {
		t.Errorf("comment:\n%s", c)
	}
	long := strings.Repeat("x", 16300)
	if out := mzOK(t, dir, append(build, "-comment", long, "s*.json")...); !bytes.Contains(out, []byte("holds only the text of -comment")) {
		t.Errorf("output:\n%s", out)
	}
	if c := testDictFile(t, dir, "a.mzd").Comment(); c != long {
		t.Errorf("comment of %d bytes, want the %d of -comment", len(c), len(long))
	}
}

// testZstdRepeat returns the zstd dictionary zd, whose content has size bytes, with the first repeat offset r.
func testZstdRepeat(zd []byte, size, r int) []byte {
	zd = slices.Clone(zd)
	binary.LittleEndian.PutUint32(zd[len(zd)-size-12:], uint32(r))
	return zd
}

func TestDictConvert(t *testing.T) {
	const maxContent = minlz.MaxDictContentSize
	hist := testDictRecords(0, 1500)
	tail := hist[len(hist)-maxContent:]
	var samples [][]byte
	for i := range 20 {
		samples = append(samples, testDictRecords(2000+i*20, 20))
	}
	zd, err := zstd.BuildDict(zstd.BuildDictOptions{ID: 1234, Contents: samples, History: hist})
	if err != nil {
		t.Fatal(err)
	}
	if z, err := zstd.InspectDictionary(zd); err != nil || !bytes.Equal(z.Content(), hist) {
		t.Fatalf("zstd dictionary content: %v", err)
	}
	content := testDictRecords(5000, 10)
	s2Dict := func(r int) []byte { return append(binary.AppendUvarint(nil, uint64(r)), content...) }
	newDict := func(c []byte, pos int) *minlz.Dict {
		d, err := minlz.NewDict(c, pos)
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	for _, tc := range []struct {
		name string
		in   []byte
		args []string
		want *minlz.Dict
	}{
		{"zstd", testZstdRepeat(zd, len(hist), 1000), nil, newDict(tail, maxContent-1000)},
		// Offset 1 is the offset blocks start with without a repeat position.
		{"zstd-repeat-1", testZstdRepeat(zd, len(hist), 1), []string{"-from", "zstd"}, newDict(tail, -1)},
		{"zstd-repeat-cut", testZstdRepeat(zd, len(hist), len(hist)), nil, newDict(tail, -1)},
		{"s2", s2Dict(10), []string{"-from", "s2"}, newDict(content, 10)},
		{"s2-repeat-size", s2Dict(len(content)), []string{"-from", "s2"}, newDict(content, -1)},
		{"raw", hist, nil, newDict(tail, -1)},
		{"raw-from", content, []string{"-from", "raw"}, newDict(content, -1)},
		{"minlz", newDict(content, 5).Bytes(), nil, newDict(content, 5)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			testWriteFiles(t, dir, map[string][]byte{"in": tc.in})
			mzOK(t, dir, slices.Concat([]string{"dict", "convert"}, tc.args, []string{"in"})...)
			mzOK(t, dir, slices.Concat([]string{"dict", "convert", "-q", "-o", "out"}, tc.args, []string{"in"})...)
			// A MinLZ dictionary is kept as it is, the others get a comment of how they were made.
			cmd := "mz dict convert"
			if tc.args != nil {
				cmd += " " + tc.args[0] + "=" + tc.args[1]
			}
			comment := regexp.MustCompile(testCommentDate + regexp.QuoteMeta(fmt.Sprintf("%s\nInput: in, %d bytes: ", cmd, len(tc.in))) + `[^\n]+$`)
			for _, name := range []string{dictFileName(tc.want.ID()), "out"} {
				d := testDictFile(t, dir, name)
				if !bytes.Equal(testBare(t, d), tc.want.Bytes()) || (tc.name == "minlz") != (d.Comment() == "") || d.Comment() != "" && !comment.MatchString(d.Comment()) {
					t.Fatalf("%s: comment %q", name, d.Comment())
				}
			}
		})
	}

	// -comment adds a line, also to the comment of a MinLZ dictionary.
	dir := t.TempDir()
	mine, err := newDict(content, 5).WithComment("mine")
	if err != nil {
		t.Fatal(err)
	}
	testWriteFiles(t, dir, map[string][]byte{"raw": content, "mine.mzd": mine.Bytes()})
	mzOK(t, dir, "dict", "convert", "-q", "-o", "a.mzd", "-comment", "added", "raw")
	mzOK(t, dir, "dict", "convert", "-q", "-o", "b.mzd", "-comment", "added", "mine.mzd")
	if d := testDictFile(t, dir, "a.mzd"); !strings.HasSuffix(d.Comment(), "raw content\nadded") {
		t.Errorf("a.mzd: comment %q", d.Comment())
	}
	if d := testDictFile(t, dir, "b.mzd"); d.Comment() != "mine\nadded" || d.ID() != mine.ID() {
		t.Errorf("b.mzd: comment %q", d.Comment())
	}
	mzFail(t, dir, "at most 16384 bytes", "dict", "convert", "-o", "c.mzd", "-comment", strings.Repeat("x", 16385), "raw")
	testWriteFiles(t, dir, map[string][]byte{"z": append(slices.Clone(zstdDictMagic), make([]byte, 100)...), "s": s2Dict(1)[:10]})
	mzFail(t, dir, "zstd dictionary", "dict", "convert", "z")
	mzFail(t, dir, "not an S2 dictionary", "dict", "convert", "-from", "s2", "s")
	mzFail(t, dir, "-from", "dict", "convert", "-from", "lz4", "s")
}

func TestDictStreams(t *testing.T) {
	t.Setenv("MZ_DICT_PATH", "")
	data := testDictRecords(0, 1000)
	d, err := minlz.NewDict(testDictRecords(100000, 80), -1)
	if err != nil {
		t.Fatal(err)
	}
	file, missing := dictFileName(d.ID()), "dictionary "+dictIDString(d.ID())+" missing"
	dir := t.TempDir()
	testWriteFiles(t, dir, map[string][]byte{"x": data, "d.mzd": d.Bytes()})

	// Streams include the dictionary, or with -dict.id only name it, at every level.
	for _, level := range [][]string{{}, {"-0"}, {"-xfast"}, {"-1"}, {"-3"}, {"-ultra"}, {"-classic"}, {"-classic", "-ultra"}, {"-simd.delta"}} {
		for _, byID := range []bool{false, true} {
			args := append([]string{"c", "-q", "-verify", "-dict", "d.mzd", "-o", "x.mz"}, level...)
			if byID {
				args = append(args, "-dict.id")
			}
			mzOK(t, dir, append(args, "x")...)
			stream, err := os.ReadFile(filepath.Join(dir, "x.mz"))
			if err != nil {
				t.Fatal(err)
			}
			got, err := io.ReadAll(minlz.NewReader(bytes.NewReader(stream)))
			if byID && !errors.Is(err, minlz.ErrDictMissing) || !byID && (err != nil || !bytes.Equal(got, data)) {
				t.Fatalf("%v: decoding without the dictionary: %v", args, err)
			}
			mzOK(t, dir, "d", "-q", "-dict", "d.mzd", "-o", "y", "x.mz")
			testFileIs(t, dir, "y", data)
		}
	}

	// A stream that only names its dictionary needs it, also to seek.
	testWriteFiles(t, dir, map[string][]byte{"in/s.mz": testDictStream(t, data, minlz.WriterDictID(d), minlz.WriterBlockSize(32<<10), minlz.WriterAddIndex(true))})
	mzFail(t, dir, missing, "d", "-o", "y", "in/s.mz")
	mzFail(t, dir, missing, "d", "-offset", "50000", "-o", "y", "in/s.mz")
	if out := mzOK(t, dir, "cat", "-dict", "d.mzd", "in/s.mz"); !bytes.Equal(out, data) {
		t.Fatal("cat -dict: wrong output")
	}
	if out := mzOK(t, dir, "tail", "-dict", "d.mzd", "-tail", "1000", "in/s.mz"); !bytes.Equal(out, data[len(data)-1000:]) {
		t.Fatal("tail -dict: wrong output")
	}
	mzFail(t, dir, "not a directory", "d", "-dict.dir", "nodir", "-o", "y", "in/s.mz")

	// It is found as <id>.mzd next to the input, in the current directory, in -dict.dir or in MZ_DICT_PATH,
	// in this order: the places after the one that has it hold another dictionary.
	other, err := minlz.NewDict(testDictRecords(200000, 10), -1)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("MZ_DICT_PATH", filepath.Join(dir, "p1")+string(os.PathListSeparator)+filepath.Join(dir, "p2"))
	places := []string{"in", ".", "dicts", "p2"}
	for i, at := range places {
		t.Run(at, func(t *testing.T) {
			files := map[string][]byte{filepath.Join(at, file): d.Bytes()}
			for _, p := range places[i+1:] {
				files[filepath.Join(p, file)] = other.Bytes()
			}
			testWriteFiles(t, dir, files)
			defer func() {
				for name := range files {
					os.Remove(filepath.Join(dir, name))
				}
			}()
			mzOK(t, dir, "d", "-q", "-dict.dir", "dicts", "-o", "y", "in/s.mz")
			testFileIs(t, dir, "y", data)
			mzOK(t, dir, "d", "-q", "-dict.dir", "dicts", "-offset", "50000", "-o", "y", "in/s.mz")
			testFileIs(t, dir, "y.part", data[50000:])
			if at == "in" {
				// Benchmarks find it next to the input too.
				mzOK(t, dir, "d", "-q", "-bench", "1", "in/s.mz")
			}
		})
	}
	// -dict comes first.
	testWriteFiles(t, dir, map[string][]byte{filepath.Join("in", file): other.Bytes()})
	mzFail(t, dir, "has the ID "+dictIDString(other.ID()), "d", "-o", "y", "in/s.mz")
	mzOK(t, dir, "d", "-q", "-dict", "d.mzd", "-o", "y", "in/s.mz")
	testFileIs(t, dir, "y", data)
	os.Remove(filepath.Join(dir, "in", file))

	// Recompressing finds the dictionary of the input as mz d does, whatever the -dict of the output.
	testWriteFiles(t, dir, map[string][]byte{filepath.Join("in", file): d.Bytes(), "o.mzd": other.Bytes()})
	mzOK(t, dir, "c", "-q", "-recomp", "-verify", "-dict", "o.mzd", "-dict.id", "-o", "r.mz", "in/s.mz")
	mzOK(t, dir, "d", "-q", "-dict", "o.mzd", "-o", "y", "r.mz")
	testFileIs(t, dir, "y", data)
	os.Remove(filepath.Join(dir, "in", file))

	// Blocks are encoded with the dictionary, and need it given, as they don't name it.
	mzOK(t, dir, "c", "-q", "-block", "-verify", "-dict", "d.mzd", "-o", "x.mzb", "x")
	block, err := os.ReadFile(filepath.Join(dir, "x.mzb"))
	if err != nil {
		t.Fatal(err)
	}
	if got, err := d.Decode(nil, block); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("block: %v", err)
	}
	if _, err := minlz.Decode(nil, block); !errors.Is(err, minlz.ErrDictMissing) {
		t.Fatalf("block decodes without the dictionary: %v", err)
	}
	mzOK(t, dir, "d", "-q", "-dict", "d.mzd", "-o", "y", "x.mzb")
	testFileIs(t, dir, "y", data)
	testWriteFiles(t, dir, map[string][]byte{file: d.Bytes()})
	mzFail(t, dir, "give the dictionary of the block with -dict", "d", "-o", "y", "x.mzb")
	mzFail(t, dir, "give one -dict", "d", "-dict", "d.mzd,d.mzd", "-o", "y", "x.mzb")
	// Blocks hold the content and the block, but stored blocks don't use the dictionary.
	big := bytes.Repeat([]byte{'b'}, minlz.MaxBlockSize)
	testWriteFiles(t, dir, map[string][]byte{"big": big})
	mzFail(t, dir, "maximum block size of 8MB minus", "c", "-block", "-dict", "d.mzd", "-o", "big.mzb", "big")
	// A download of unknown size too, before the output is replaced.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.(http.Flusher).Flush()
		w.Write(big)
	}))
	defer srv.Close()
	testWriteFiles(t, dir, map[string][]byte{"big.mzb": []byte("old")})
	mzFail(t, dir, "maximum block size of 8MB minus", "c", "-block", "-dict", "d.mzd", "-o", "big.mzb", srv.URL)
	testFileIs(t, dir, "big.mzb", []byte("old"))
	// A stream benchmark reads a download of unknown size too.
	mzOK(t, dir, "c", "-q", "-bench", "1", srv.URL)
	mzOK(t, dir, "c", "-q", "-block", "-0", "-verify", "-dict", "d.mzd", "-o", "big.mzb", "big")
	mzOK(t, dir, "d", "-q", "-dict", "d.mzd", "-o", "big", "big.mzb")
	testFileIs(t, dir, "big", big)

	// A block size that leaves no room after the content is refused before the output is replaced.
	const tooSmall = "too small for a dictionary content"
	testWriteFiles(t, dir, map[string][]byte{"o": []byte("old")})
	mzFail(t, dir, tooSmall, "c", "-dict", "d.mzd", "-bs", "8K", "-o", "o", "x")
	if out, err := runMZ(t, dir, "x", "c", "-dict", "d.mzd", "-bs", "8K", "-o", "o", "-"); err == nil || !bytes.Contains(out, []byte(tooSmall)) {
		t.Fatalf("stdin, -bs 8K: %v\n%s", err, out)
	}
	testFileIs(t, dir, "o", []byte("old"))

	// No output overwrites a -dict file, which streams that only name the dictionary need.
	// A sidecar is refused before the main output "d" is replaced.
	testWriteFiles(t, dir, map[string][]byte{"d.mzs": d.Bytes(), "d": []byte("old")})
	if out, err := runMZ(t, dir, "x", "c", "-dict", "d.mzs", "-search", "-search.sidecar", "-o", "d", "-"); err == nil || !bytes.Contains(out, []byte("would overwrite an input")) {
		t.Fatalf("stdin, sidecar over -dict: %v\n%s", err, out)
	}
	testFileIs(t, dir, "d", []byte("old"))
	for _, args := range [][]string{
		{"c", "-dict", "d.mzd", "-dict.id", "-o", "d.mzd", "x"},
		{"c", "-dict", "d.mzd", "-dict.id", "-o", "./d.mzd", "d.mzd"},
		{"c", "-block", "-dict", "d.mzd", "-o", "./d.mzd", "d.mzd"},
		{"c", "-block", "-dict", "d.mzd", "-o", "d.mzd", "x"},
		{"c", "-dict", "d.mzs", "-search", "-search.sidecar", "-o", "d", "x"},
		{"d", "-dict", "d.mzd", "-o", "d.mzd", "in/s.mz"},
		{"sidecar", "build", "-dict", "d.mzd", "-o", "d.mzd", "in/s.mz"},
	} {
		mzFail(t, dir, "would overwrite an input", args...)
		testFileIs(t, dir, "d.mzd", d.Bytes())
		testFileIs(t, dir, "d.mzs", d.Bytes())
		testFileIs(t, dir, "d", []byte("old"))
	}

	// Nor does -rm remove it, and it refuses before writing any output. Streams that include it don't need it.
	os.Remove(filepath.Join(dir, "x.mz"))
	os.Remove(filepath.Join(dir, "x.mzb"))
	for _, args := range [][]string{
		{"c", "-q", "-rm", "-dict", "d.mzd", "-dict.id", "x", "./d.mzd"},
		{"c", "-q", "-rm", "-block", "-dict", "d.mzd", "x", "d.mzd"},
	} {
		mzFail(t, dir, "-rm would remove", args...)
		testFileIs(t, dir, "x", data)
		testFileIs(t, dir, "d.mzd", d.Bytes())
		for _, out := range []string{"x.mz", "x.mzb"} {
			if _, err := os.Stat(filepath.Join(dir, out)); err == nil {
				t.Fatalf("%v wrote %s", args, out)
			}
		}
	}
	mzOK(t, dir, "c", "-q", "-rm", "-dict", "d.mzd", "-dict.id", "x")
	mzOK(t, dir, "c", "-q", "-rm", "-dict", "d.mzd", "d.mzd")
	mzOK(t, dir, "d", "-q", "d.mzd.mz")
	mzOK(t, dir, "d", "-q", "-dict", "d.mzd", "-o", "y", "x.mz")
	testFileIs(t, dir, "y", data)
}

func TestDictBench(t *testing.T) {
	d, err := minlz.NewDict(testDictRecords(100000, 80), -1)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	testWriteFiles(t, dir, map[string][]byte{"x": testDictRecords(0, 1000), "d.mzd": d.Bytes(), "empty": nil})
	// The time with the dictionary against without it is valid also for an empty block.
	if out := mzOK(t, dir, "c", "-dict", "d.mzd", "-bench", "1", "-block", "-cpu", "1", "empty"); !regexp.MustCompile(`Dictionary: \S+ size, \d+\.\d+x time`).Match(out) {
		t.Errorf("empty block:\n%s", out)
	}
	// The block and the content must fit in a block before either is timed, unless the block is stored.
	testWriteFiles(t, dir, map[string][]byte{"big": bytes.Repeat([]byte{'b'}, minlz.MaxBlockSize)})
	mzFail(t, dir, "maximum block size of 8MB minus", "c", "-dict", "d.mzd", "-bench", "1", "-block", "-cpu", "1", "big")
	mzOK(t, dir, "c", "-0", "-dict", "d.mzd", "-bench", "1", "-block", "-cpu", "1", "big")
	// -bench compresses with and without the dictionary, and -verify decodes with it, also streams that only name it.
	for _, args := range [][]string{{"-bench", "2", "-bs", "16K"}, {"-bench", "1", "-verify", "-dict.id", "-bs", "16K"}, {"-bench", "1", "-verify", "-block", "-cpu", "1"}} {
		out := mzOK(t, dir, append(append([]string{"c", "-dict", "d.mzd"}, args...), "x")...)
		for _, want := range []string{"without dictionary", "with dictionary", "Dictionary: "} {
			if !bytes.Contains(out, []byte(want)) {
				t.Errorf("%v: want %q in:\n%s", args, want, out)
			}
		}
	}
}

func TestDictExtract(t *testing.T) {
	t.Setenv("MZ_DICT_PATH", "")
	data := testDictRecords(0, 300)
	var dicts [3]*minlz.Dict
	for i := range dicts {
		d, err := minlz.NewDict(testDictRecords(100000*(i+1), 50), -1)
		if err != nil {
			t.Fatal(err)
		}
		dicts[i] = d
	}
	// Streams that include dictionaries 0, 0 again and 1, and that only name 0 and 2.
	first := testDictStream(t, data, minlz.WriterDict(dicts[0]))
	cat := slices.Concat(first, first, testDictStream(t, data, minlz.WriterDictID(dicts[0])),
		testDictStream(t, data, minlz.WriterDict(dicts[1])), testDictStream(t, data, minlz.WriterDictID(dicts[2])))
	dir := t.TempDir()
	testWriteFiles(t, dir, map[string][]byte{"cat.mz": cat, "id.mz": testDictStream(t, data, minlz.WriterDictID(dicts[1])),
		"cut1.mz": cat[:100], "cut2.mz": cat[:len(first)-10]})
	out := mzOK(t, dir, "dict", "extract", "cat.mz")
	for _, d := range dicts[:2] {
		testFileIs(t, dir, dictFileName(d.ID()), d.Bytes())
	}
	if _, err := os.Stat(filepath.Join(dir, dictFileName(dicts[2].ID()))); err == nil {
		t.Error("a dictionary that is only named was written")
	}
	// One line per dictionary written, and one on stderr for the one only named.
	want := fmt.Sprintf("%s: %d bytes from cat.mz at offset 11\n", dictFileName(dicts[0].ID()), len(dicts[0].Bytes()))
	if bytes.Count(out, []byte(" bytes from cat.mz at offset ")) != 2 || !bytes.Contains(out, []byte(want)) ||
		bytes.Count(out, []byte("is only named")) != 1 || !bytes.Contains(out, []byte(dictIDString(dicts[2].ID())+" at offset")) {
		t.Errorf("output:\n%s", out)
	}
	// The extracted dictionary decodes a stream that only names it, found next to it.
	mzOK(t, dir, "d", "-q", "-o", "y", "id.mz")
	testFileIs(t, dir, "y", data)

	// A file that holds the dictionary is kept, also with -safe, which refuses to overwrite another.
	if out := mzOK(t, dir, "dict", "extract", "-safe", "cat.mz"); bytes.Count(out, []byte("already, kept")) != 2 {
		t.Errorf("output:\n%s", out)
	}
	testWriteFiles(t, dir, map[string][]byte{dictFileName(dicts[0].ID()): []byte("other")})
	mzFail(t, dir, "exists", "dict", "extract", "-safe", "cat.mz")
	testWriteFiles(t, dir, map[string][]byte{"out/f": nil})
	mzOK(t, dir, "dict", "extract", "-q", "-o", "out", "cat.mz")
	testFileIs(t, dir, filepath.Join("out", dictFileName(dicts[1].ID())), dicts[1].Bytes())
	mzFail(t, dir, "is not a MinLZ stream", "dict", "extract", "y")
	mzFail(t, dir, "cut1.mz: unexpected EOF", "dict", "extract", "-o", "out", "cut1.mz")
	mzFail(t, dir, "cut2.mz: unexpected EOF", "dict", "extract", "-o", "out", "cut2.mz")

	// No dictionary is written over an input: a stream named as the dictionary it includes, or a later input.
	self, two := dictFileName(dicts[2].ID()), testDictStream(t, data, minlz.WriterDict(dicts[2]))
	testWriteFiles(t, dir, map[string][]byte{self: two, "two.mz": two})
	mzFail(t, dir, "would overwrite an input", "dict", "extract", self)
	testFileIs(t, dir, self, two)
	mzFail(t, dir, "would overwrite an input", "dict", "extract", "two.mz", self)
	testFileIs(t, dir, self, two)
}

// TestDictOutputModes checks that dictionaries and saved parts, which hold bytes of their input, get no read
// permission that it lacks, but stay writable.
func TestDictOutputModes(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("no permission bits on Windows")
	}
	d, err := minlz.NewDict(testDictRecords(1000, 50), -1)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	files := map[string][]byte{"raw": testDictRecords(0, 50), "d.mzd": d.Bytes(), "ex/f": nil, "parts/f": nil,
		// Outputs that exist keep their mode, but lose the read permissions that the input lacks: only those.
		"b.mzd": []byte("old"), "c.mzd": []byte("old"),
		"s.mz": testDictStream(t, testDictRecords(0, 300), minlz.WriterDict(d))}
	for i := range 10 {
		files[fmt.Sprintf("s%d.json", i)] = testDictRecords(i*30, 30)
	}
	testWriteFiles(t, dir, files)
	// One private sample is enough to make the built dictionary private.
	for _, name := range []string{"raw", "d.mzd", "s.mz", "s3.json"} {
		if err := os.Chmod(filepath.Join(dir, name), 0o500); err != nil {
			t.Fatal(err)
		}
	}
	for name, mode := range map[string]os.FileMode{"b.mzd": 0o664, "c.mzd": 0o755} {
		if err := os.Chmod(filepath.Join(dir, name), mode); err != nil {
			t.Fatal(err)
		}
	}
	// A reader that has the old file open must not read the new one, which only the owner may read.
	old, err := os.Open(filepath.Join(dir, "b.mzd"))
	if err != nil {
		t.Fatal(err)
	}
	defer old.Close()
	mzOK(t, dir, "dict", "build", "-q", "-effort", "1", "-size", "1K", "-o", "b.mzd", "s*.json")
	if b, err := io.ReadAll(old); err != nil || string(b) != "old" {
		t.Errorf("the open b.mzd reads %q (%v), want its old content", b, err)
	}
	// A replacement that can't be written leaves the old file: here the file size limit stops it.
	t.Run("size-limit", func(t *testing.T) {
		exe, err := os.Executable()
		if err != nil {
			t.Fatal(err)
		}
		// Exit code 3 is a shell that can't set the limit.
		cmd := exec.Command("sh", "-c", `ulimit -f 0 || exit 3; exec "$@"`, "sh", exe, "dict", "convert", "-q", "-o", "c.mzd", "raw")
		cmd.Dir, cmd.Env = dir, append(os.Environ(), "MZ_TEST_RUN_MAIN=1", "GORACE="+os.Getenv("GORACE")+" atexit_sleep_ms=0")
		out, err := cmd.CombinedOutput()
		var ee *exec.ExitError
		switch {
		case err != nil && !errors.As(err, &ee):
			t.Skip("no shell:", err)
		case ee != nil && ee.ExitCode() == 3:
			t.Skipf("no file size limit:\n%s", out)
		// mz fails writing the file beside c.mzd that replaces it.
		case ee == nil || ee.ExitCode() != 2 || !bytes.Contains(out, []byte("ERROR: write ")) || !bytes.Contains(out, []byte(".c.mzd.")):
			t.Errorf("mz dict convert with a file size limit of 0: %v, want exit code 2 and the failed write in:\n%s", err, out)
		}
		testFileIs(t, dir, "c.mzd", []byte("old"))
		if left, err := filepath.Glob(filepath.Join(dir, ".c.mzd.*")); err != nil || len(left) > 0 {
			t.Errorf("files left: %v (%v)", left, err)
		}
	})
	mzOK(t, dir, "dict", "convert", "-q", "-o", "c.mzd", "raw")
	mzOK(t, dir, "dict", "extract", "-q", "-o", "ex", "s.mz")
	mzOK(t, dir, "dict", "info", "-save", "parts", "d.mzd")
	parts, err := filepath.Glob(filepath.Join(dir, "parts", dictIDString(d.ID())+".*"))
	if err != nil || len(parts) != 2 {
		t.Fatalf("saved parts %v: %v", parts, err)
	}
	want := map[string]os.FileMode{filepath.Join(dir, "b.mzd"): 0o620, filepath.Join(dir, "c.mzd"): 0o711, filepath.Join(dir, "ex", dictFileName(d.ID())): 0o600}
	for _, name := range parts {
		want[name] = 0o600
	}
	for name, mode := range want {
		st, err := os.Stat(name)
		if err != nil {
			t.Fatal(err)
		}
		if st.Mode().Perm() != mode {
			t.Errorf("%s: mode %v, want %v", name, st.Mode(), mode)
		}
	}
}

func TestDictLevelAliases(t *testing.T) {
	for _, c := range []struct {
		name, same string
	}{{"-1", "xfast"}, {"4", "ultra"}} {
		for _, classic := range []bool{false, true} {
			got, err := dictLevel(c.name, classic)
			want, _ := dictLevel(c.same, classic)
			if err != nil || got != want {
				t.Errorf("-level %s, classic %v: level %d, %v, want %d", c.name, classic, got, err, want)
			}
		}
	}
}

func TestEncOpts(t *testing.T) {
	for _, c := range []struct {
		in, want string // The steps as -enc.opts takes them, or a part of the error.
		err      bool
	}{
		{"", "(none)", false},
		{"shape=0,ent=0", "(none)", false},
		{"split=1,ent=2,shape", "split=1,ent=2,shape", false},
		{"shape, minmatch=4 ,noov", "noov=1,shape,minmatch=4", false},
		{"split", "split=1", false},
		{"opcost=4,near=1,backref=3", "opcost=4,near,backref=3", false},
		{"foo", `unknown option "foo"`, true},
		{"split=3", "split=3: must be 0 to 2", true},
		{"split = 1, shape", "split=1,shape", false},
		{"split=1,split=0", "split given twice", true},
		{"bigchunks,smallchunks", "smallchunks", false},
		{"smallchunks,bigchunks", "bigchunks", false},
		{"smallchunks,bigchunks=0", "smallchunks", false},
		{"shape=2", "shape=2: must be 0 to 1", true},
		{"ent=-1", "must be 0 to 6", true},
		{"ent=x", "must be 0 to 6", true},
	} {
		st, err := parseEncOpts(c.in)
		if c.err {
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Errorf("%q: got %v, want an error with %q", c.in, err, c.want)
			}
			continue
		}
		if err != nil || st.String() != c.want {
			t.Errorf("%q: got %q, %v, want %q", c.in, st, err, c.want)
		}
		if back, err := parseEncOpts(st.String()); c.want != "(none)" && (err != nil || back != st) {
			t.Errorf("%q: %q parses to %q, %v", c.in, st, back, err)
		}
	}
	// The steps are those the library takes.
	for _, k := range encOptKeys {
		if _, err := minlz.EncodeOpt(nil, []byte("abcabcabc"), minlz.LevelBalancedSIMD, k.opt(max(1, k.max))); err != nil {
			t.Errorf("%s=%d: %v", k.key, max(1, k.max), err)
		}
		if _, err := minlz.EncodeOpt(nil, []byte("abcabcabc"), minlz.LevelBalancedSIMD, k.opt(k.max+1)); k.max > 0 && err == nil {
			t.Errorf("%s=%d: no error", k.key, k.max+1)
		}
	}

	// Streams, blocks and -bench take the options: storing every stream makes the output larger.
	dir := t.TempDir()
	data := testDictRecords(0, 20000)
	testWriteFiles(t, dir, map[string][]byte{"x": data})
	size := func(name string) int64 {
		st, err := os.Stat(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		return st.Size()
	}
	for _, block := range []bool{false, true} {
		args := []string{"c", "-q"}
		if block {
			args = append(args, "-block")
		}
		mzOK(t, dir, append(args, "-o", "plain", "x")...)
		mzOK(t, dir, append(args, "-enc.opts", "ent=6,split=2", "-o", "opts", "x")...)
		if size("opts") <= size("plain") {
			t.Errorf("block %v: %d bytes with ent=6, %d without", block, size("opts"), size("plain"))
		}
		b, err := os.ReadFile(filepath.Join(dir, "opts"))
		if err != nil {
			t.Fatal(err)
		}
		var got []byte
		if block {
			got, err = minlz.Decode(nil, b)
		} else {
			got, err = io.ReadAll(minlz.NewReader(bytes.NewReader(b)))
		}
		if err != nil || !bytes.Equal(got, data) {
			t.Errorf("block %v: round trip: %v", block, err)
		}
	}
	// -bench applies them: storing every stream compresses less.
	benchSize := func(args ...string) int {
		out := mzOK(t, dir, append([]string{"c", "-bench", "1", "-block", "-cpu", "1"}, args...)...)
		m := regexp.MustCompile(`\d+ -> (\d+) bytes`).FindAllSubmatch(out, -1)
		if len(m) == 0 {
			t.Fatalf("-bench %v:\n%s", args, out)
		}
		n, _ := strconv.Atoi(string(m[0][1]))
		return n
	}
	if plain, opts := benchSize("x"), benchSize("-enc.opts", "ent=6", "x"); opts <= plain {
		t.Errorf("-bench: %d bytes with ent=6, %d without", opts, plain)
	}
	mzFail(t, dir, "split=9: must be 0 to 2", "c", "-enc.opts", "split=9", "x")
}

func TestTune(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	testWriteFiles(t, dir, map[string][]byte{"x": testDictRecords(0, 5000)})
	// The default prints the first row and at most one per size cost: 0.25 to 32% and -max. -all also climbs without a beam.
	// The default runs with -v, whose steps are checked below.
	var verbose []byte
	for _, all := range []bool{false, true} {
		args := []string{"tune", "-v", "-time", "1ms", "-bs", "64K", "-bs.min", "16K", "-level", "xfast,2", "-min", "0", "-max", "20", "x"}
		if all {
			args = append(args[:1], append([]string{"-all", "-beam", "1"}, args[2:]...)...)
		}
		out := mzOK(t, dir, args...)
		if !all {
			verbose = out
		}
		// The rows of the table after its header: no row is larger without decoding faster.
		_, table, ok := bytes.Cut(out, []byte("-enc.opts\n"))
		table, use, ok2 := bytes.Cut(table, []byte("\nTo use a row, copy its last column into mz c, leaving -enc.opts out for (none), for example:\n$ mz "))
		if !ok || !ok2 {
			t.Fatalf("no table:\n%s", out)
		}
		var rows int
		var lastSize, lastDec float64
		var example []string
		for line := range strings.Lines(string(table)) {
			f := strings.Fields(line)
			// An encode the timer doesn't tell from none prints no speed, which -time 1ms allows.
			if len(f) == 9 && f[6] == "-" {
				f = slices.Insert(f, 7, "")
			}
			if len(f) != 10 {
				t.Fatalf("row %q:\n%s", line, out)
			}
			size, _ := strconv.ParseFloat(strings.TrimSuffix(f[1], "%"), 64)
			dec, _ := strconv.ParseFloat(f[3], 64)
			// Rows that the race finds faster can print the same rounded speed.
			if rows > 0 && (size < lastSize || dec < lastDec) {
				t.Errorf("-all %v: row %q after size %.2f%%, decode %.0f MB/s", all, line, lastSize, lastDec)
			}
			if bs, err := toSize(f[8]); err != nil || bs < 16<<10 || bs > 64<<10 {
				t.Errorf("-all %v: row %q: block size %s", all, line, f[8])
			}
			if _, err := parseEncOpts(f[9]); f[9] != "(none)" && err != nil {
				t.Errorf("-all %v: row %q: %v", all, line, err)
			}
			if rows <= 2 {
				example = f
			}
			rows, lastSize, lastDec = rows+1, size, dec
		}
		// A single row is a correct result: the final timing can find no row faster than the first. TestTunePick
		// checks the rows picked by size.
		if rows < 1 || !all && rows > 10 {
			t.Errorf("-all %v: %d rows:\n%s", all, rows, out)
		}
		// The example under the table compresses the input with the third row.
		want := "c -" + example[0] + " -bs=" + example[8]
		if example[9] != "(none)" {
			want += " -enc.opts=" + example[9]
		}
		if want += " x"; strings.TrimSpace(string(use)) != want {
			t.Errorf("-all %v: example %q, want %q:\n%s", all, use, want, out)
		}
		if !all {
			mzOK(t, dir, strings.Fields(want)...)
		}
	}
	// -v prints every combination tried. Each is timed once per level: reached again, it keeps that timing.
	out := verbose
	timed, again, passed := map[string]bool{}, 0, 0
	// A round that skipped tries and found no step is tried again with all before the climb ends.
	skipped, stepped, all := map[string]bool{}, map[string]bool{}, map[string]bool{}
	named, stepName := map[string]bool{}, regexp.MustCompile(`^step (\d+)([a-z]+)(?: \(from (\d+[a-z]+)\))?$`)
	// Each level tells why it is done, in the round after its last step.
	doneAt, lastStep := map[string]int{}, map[string]int{}
	for line := range strings.Lines(string(out)) {
		line = strings.TrimSpace(line[strings.LastIndexByte(line, '\r')+1:])
		level, rest, ok := strings.Cut(strings.TrimPrefix(line, "level "), " ")
		if round, what, ok := strings.Cut(rest, ": "); ok && strings.HasPrefix(line, "level ") && strings.HasSuffix(level, ",") {
			switch r := level + " " + round; {
			case strings.HasPrefix(what, "tried less often:"):
				skipped[r] = true
			case what == "no step; trying all":
				all[r] = true
			case strings.HasPrefix(what, "done: "):
				doneAt[level], _ = strconv.Atoi(strings.TrimPrefix(round, "step "))
			default:
				// Steps name their combination, and the one of the round before that they continue unless it has their letter.
				m := stepName.FindStringSubmatch(round)
				if m == nil {
					t.Fatalf("step %q:\n%s", round, out)
				}
				stepped[level+" step "+m[1]], named[level+" "+m[1]+m[2]] = true, true
				from := m[3]
				n, _ := strconv.Atoi(m[1])
				if from == "" && n > 1 {
					from = strconv.Itoa(n-1) + m[2]
				}
				lastStep[level] = max(lastStep[level], n)
				if from != "" && !named[level+" "+from] {
					t.Errorf("%s %s continues no step:\n%s", level, round, out)
				}
			}
		}
		if !ok || !strings.HasPrefix(line, "level ") || strings.HasSuffix(level, ",") {
			continue
		}
		label, _, _ := strings.Cut(rest, " size ")
		key := level + " " + strings.TrimSpace(label)
		switch {
		case strings.HasSuffix(line, "(timed before)"):
			again++
		case timed[key]:
			t.Errorf("%s timed twice:\n%s", key, out)
		default:
			timed[key] = true
			// A try that qualifies or nearly does is timed in more passes at once, as one.
			if strings.HasSuffix(line, ", timed again)") {
				passed++
			}
		}
	}
	for r := range skipped {
		if !stepped[r] && !all[r] {
			t.Errorf("level %s: no step, and not tried again with all:\n%s", r, out)
		}
	}
	if len(doneAt) != 2 {
		t.Errorf("%d levels tell they are done, want 2:\n%s", len(doneAt), out)
	}
	for level, n := range doneAt {
		if n != lastStep[level]+1 {
			t.Errorf("level %s done at step %d, after step %d:\n%s", level, n, lastStep[level], out)
		}
	}
	if passed == 0 {
		t.Errorf("no try timed again:\n%s", out)
	}
	t.Logf("%d combinations timed, %d reached again, %d timed again at once; %d rounds skipped tries, %d tried again with all",
		len(timed), again, passed, len(skipped), len(all))
	// Options don't change stored blocks, which tune tells.
	rnd, x := make([]byte, 128<<10), uint64(1)
	for i := range rnd {
		x ^= x << 13
		x ^= x >> 7
		x ^= x << 17
		rnd[i] = byte(x >> 32)
	}
	testWriteFiles(t, dir, map[string][]byte{"rnd": rnd})
	if out := mzOK(t, dir, "tune", "-time", "1ms", "-bs", "64K", "-bs.min", "32K", "-level", "xfast", "rnd"); !bytes.Contains(out, []byte("doesn't compress")) {
		t.Errorf("random input:\n%s", out)
	}
	mzFail(t, dir, "is not a decoder", "tune", "-tiers", "neon", "x")
	mzFail(t, dir, "unknown -level", "tune", "-level", "5", "x")
	mzFail(t, dir, "-bs.min out of range", "tune", "-bs", "1M", "-bs.min", "2M", "x")
}

// TestTuneSlots checks how long tries that gained little wait: 1, 2, then at most 4 rounds, not after a step on that
// gains half of -min or a try that qualifies, and never in a round that tries all.
func TestTuneSlots(t *testing.T) {
	const minGain = 0.02
	s := newTuneSlots(4)
	// waits returns the rounds slot k waits, running rounds without its tries.
	waits := func(k int) int {
		n := 0
		for ; s.skip(k); n++ {
			s.end(minGain)
		}
		return n
	}
	s.note(0, 0.001, false) // a step on that gains little
	s.note(1, 0.05, false)  // a step off that doesn't qualify
	s.note(2, 0.015, false) // a step on that gains over half of -min
	s.end(minGain)
	if !s.waiting() || s.skip(2) || s.skip(3) {
		t.Fatalf("waits %v", s.wait)
	}
	s.all = true
	if s.waiting() || s.skip(0) {
		t.Fatal("a round that tries all skips")
	}
	s.all = false
	for i, want := range []int{1, 2, 4, 4} {
		if i > 0 {
			s.note(0, -0.01, false)
			s.end(minGain)
		}
		if got := waits(0); got != want {
			t.Fatalf("miss %d: waits %d rounds, want %d", i+1, got, want)
		}
	}
	s.note(0, 0.03, true)
	s.end(minGain)
	if s.skip(0) || s.miss[0] != 0 {
		t.Fatalf("after a hit: wait %d, miss %d", s.wait[0], s.miss[0])
	}
}

// TestTuneCommand checks the mz c command that tune prints: levels as mz c takes them, and inputs as a shell takes them.
func TestTuneCommand(t *testing.T) {
	st, err := parseEncOpts("split=1,shape")
	if err != nil {
		t.Fatal(err)
	}
	// Windows shells don't take single quotes; "$" and "'" are no specials there.
	quote := func(posix, windows string) string {
		if runtime.GOOS == "windows" {
			return windows
		}
		return posix
	}
	for _, c := range []struct {
		p      tunePoint
		inputs []string
		want   string
	}{
		{tunePoint{level: minlz.LevelBalancedSIMD, bs: 8 << 20}, []string{"silesia.tar"}, "mz c -2 -bs=8M silesia.tar"},
		{tunePoint{level: minlz.LevelSuperFastSIMD, bs: 64 << 10, steps: st}, []string{"a", "b"}, "mz c -xfast -bs=64K -enc.opts=split=1,shape a b"},
		// tune opens "-" as a file, which mz c takes as stdin.
		{tunePoint{level: minlz.LevelUltraSIMD, bs: 1 << 20}, []string{"-", "-x"}, "mz c -ultra -bs=1M ./- -x"},
		// mz c reads options up to the first input.
		{tunePoint{level: minlz.LevelFastestSIMD, bs: 1 << 20}, []string{"-x", "-y"}, "mz c -1 -bs=1M -- -x -y"},
		{tunePoint{level: minlz.LevelSmallestSIMD, bs: 1 << 20}, []string{"a b", "a$b", "it's", "dir/f-1.2_x+y,z@h:p"},
			"mz c -3 -bs=1M " + quote(`'a b' 'a$b' 'it'\''s'`, `"a b" "a$b" "it's"`) + " dir/f-1.2_x+y,z@h:p"},
	} {
		if got := tuneCommand(c.p, c.inputs); got != c.want {
			t.Errorf("%q: got %q, want %q", c.inputs, got, c.want)
		}
	}
	if got, want := shellArg(`C:\data\x`), quote(`'C:\data\x'`, `C:\data\x`); got != want {
		t.Errorf(`C:\data\x: got %q, want %q`, got, want)
	}
}

// TestTuneFrontier checks the points that no other beats: of the same blocks, the one with the fewest options, and a
// point that is no smaller only if it decodes more than half of -min faster, or any faster with -all.
func TestTuneFrontier(t *testing.T) {
	var one, two encSteps
	one[0], two[0], two[1] = 1, 1, 1
	all := func() []tunePoint {
		return []tunePoint{
			{size: 100, dec: []float64{100}, sum: 1},
			{size: 100, dec: []float64{110}, sum: 1, steps: one},   // the same blocks with an option
			{size: 101, dec: []float64{100.5}, sum: 2},             // faster by less than half of -min
			{size: 102, dec: []float64{103}, sum: 3, steps: one},   // faster by more
			{size: 102, dec: []float64{110}, sum: 4, steps: two},   // as small, and faster by more
			{size: 103, dec: []float64{110.2}, sum: 5, steps: one}, // faster by less
			{size: 104, dec: []float64{109}, sum: 6},               // slower
		}
	}
	for _, c := range []struct {
		all  bool
		want []uint64
	}{{false, []uint64{1, 4}}, {true, []uint64{1, 2, 4, 5}}} {
		var got []uint64
		for _, p := range (&tuner{minGain: 0.02, all: c.all}).frontier(all()) {
			got = append(got, p.sum)
		}
		if !slices.Equal(got, c.want) {
			t.Errorf("-all %v: points %v, want %v", c.all, got, c.want)
		}
	}
	// Of the same blocks and as many options, the smallest steps: minmatch=3 that makes the blocks of lits is lits.
	lits, _ := parseEncOpts("lits")
	mm3, _ := parseEncOpts("minmatch=3")
	same := []tunePoint{{size: 1, dec: []float64{2}, sum: 9, steps: mm3}, {size: 1, dec: []float64{1}, sum: 9, steps: lits}}
	if f := (&tuner{minGain: 0.02}).frontier(same); len(f) != 1 || f[0].steps != lits {
		t.Errorf("the same blocks: %v, want %v", f, lits)
	}
	// Of the same blocks also with other blocks between: the second of sum 1 doesn't take the place of sum 2.
	between := []tunePoint{{size: 1, dec: []float64{100}, sum: 1}, {size: 1, dec: []float64{110}, sum: 2, steps: one},
		{size: 1, dec: []float64{120}, sum: 1, steps: two}}
	if f := (&tuner{minGain: 0.02}).frontier(between); len(f) != 1 || f[0].sum != 2 {
		t.Errorf("the same blocks with others between: %v, want sum 2", f)
	}
}

// TestTunePick checks the rows tune picks from the frontier by size: the first, and the largest within each size cost
// of 0.25 to 32% and -max. -all takes the whole frontier.
func TestTunePick(t *testing.T) {
	var front []tunePoint
	for _, s := range []int{10000, 10010, 10020, 10040, 10060, 10150, 11000, 13000, 16000} {
		front = append(front, tunePoint{size: s})
	}
	var got []int
	for _, p := range (&tuner{maxSize: 0.5}).pick(front) {
		got = append(got, p.size)
	}
	if want := []int{10000, 10020, 10040, 10060, 10150, 11000, 13000}; !slices.Equal(got, want) {
		t.Errorf("picked %v, want %v", got, want)
	}
	if got := (&tuner{maxSize: 0.5, all: true}).pick(front); len(got) != len(front) {
		t.Errorf("-all picked %d of %d", len(got), len(front))
	}
}
