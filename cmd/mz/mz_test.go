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
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/klauspost/compress/zstd"
	"github.com/minio/minlz"
	"github.com/zeebo/xxh3"
)

// TestMain lets tests run the CLI in a child process, since exitErr exits.
func TestMain(m *testing.M) {
	if os.Getenv("MZ_TEST_RUN_MAIN") == "1" {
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
	cmd.Env = append(os.Environ(), "MZ_TEST_RUN_MAIN=1")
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
		want := fmt.Sprintf("dictionary %s, %d bytes, with content of %d bytes in ", dictIDString(d.ID()), len(d.Bytes()), d.ContentSize())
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
	a, err := os.ReadFile(filepath.Join(dir, "a.mzd"))
	if err != nil {
		t.Fatal(err)
	}
	testFileIs(t, dir, "b.mzd", a)
	if d, err := minlz.ParseDict(a); err != nil || d.ContentSize() == 0 || d.ContentSize() > 4096 {
		t.Fatalf("a.mzd: %v", err)
	}
	var n, size int
	if _, err := fmt.Sscanf(string(out), "Samples: %d, %d bytes.", &n, &size); err != nil || n < 30 || size > 16<<10 {
		t.Errorf("%d samples of %d bytes (%v):\n%s", n, size, err, out)
	}
	// The held-out samples compress better with the dictionary.
	if !bytes.Contains(out, []byte("with it (-")) {
		t.Errorf("output:\n%s", out)
	}

	mzFail(t, dir, "at least 2", "dict", "build", "-train", "3K", "s00.json", "s01.json")
	mzFail(t, dir, "-size", "dict", "build", "-size", "200K", "s*.json")
	mzFail(t, dir, "-level", "dict", "build", "-level", "2,4", "s*.json")
	mzFail(t, dir, "-o takes one level", "dict", "build", "-level", "1,2", "-o", "c.mzd", "s*.json")
}

func TestDictBuildPhrases(t *testing.T) {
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
		if bytes.HasPrefix(out[i:], []byte("  phrases:   none\n")) {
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
	if !bytes.Contains(out, []byte(fmt.Sprintf("dictionary %s, %d bytes, with content of 2048 bytes in ", dictIDString(d.ID()), len(d.Bytes())))) {
		t.Errorf("output:\n%s", out)
	}
	_, d4 := build("-classic", "-level", "2", "-cpu", "4")
	if !bytes.Equal(d4.Bytes(), d.Bytes()) {
		t.Error("-cpu 4 builds another dictionary than -cpu 1")
	}
	// A lower share keeps at least the phrases of a higher one.
	var most int
	for _, args := range [][]string{{"-phrases.min", "0.0001%"}, {"-phrases.min", "1%"}, {"-phrases", "5"}, {"-phrases.size", "200"}, {"-effort", "1"}, {"-effort", "3"}} {
		out, d := build(append([]string{"-classic", "-level", "3"}, args...)...)
		k, s := phrases(out)
		most = max(most, k)
		if k == 0 || d.Info().PhraseEntries != k || args[1] == "1%" && k > most || args[0] == "-phrases" && k > 5 || args[0] == "-phrases.size" && s > 200 {
			t.Errorf("%v: %d phrases in %d bytes, in:\n%s", args, k, s, out)
		}
	}

	// Without a phrase book, the content is stored compressed, unlike the dictionaries of mz dict convert,
	// which have it as it is after 2 bytes.
	for _, args := range [][]string{{"-classic", "-level", "xfast"}, {"-level", "xfast"}, {"-classic", "-level", "2", "-phrases", "0"}} {
		out, d := build(args...)
		k, reported := 0, bytes.Contains(out, []byte("phrases:"))
		if reported {
			k, _ = phrases(out)
		}
		if d.Info().PhraseEntries != -1 || len(d.Bytes()) >= 9+2+d.ContentSize() || k != 0 || reported == (args[len(args)-1] == "0") {
			t.Errorf("%v: dictionary of %d bytes, %+v, in:\n%s", args, len(d.Bytes()), d.Info(), out)
		}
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

func TestDictBuildStream(t *testing.T) {
	dir := t.TempDir()
	data := testDictRecords(0, 3000)
	testWriteFiles(t, dir, map[string][]byte{"x.json": data})
	// One file is a stream with blocks of -bs minus the content. These are shorter than the samples of block starts,
	// so the samples are whole blocks, and a quarter of them, spread over the file, is held out.
	const block = 64<<10 - 4<<10
	blocks := (len(data) + block - 1) / block
	out := mzOK(t, dir, "dict", "build", "-bs", "64K", "-size", "4K", "-level", "1,2", "-cpu", "4", "x.json")
	held := blocks - blocks*3/4
	for _, want := range []string{
		fmt.Sprintf("Stream:      %d blocks of %d bytes\n", blocks, block),
		fmt.Sprintf("Samples:     the first %d bytes of %d blocks, %d bytes. Held out to test: %d, %d bytes\n", block, blocks, len(data), held, held*block),
	} {
		if !bytes.Contains(out, []byte(want)) {
			t.Errorf("want %q in:\n%s", want, out)
		}
	}
	for _, d := range testDictBuilt(t, dir, out, "1", "2") {
		want := fmt.Sprintf("in stream: the dictionary takes %d bytes in a stream that includes it", 4+len(d.Bytes()))
		if d.ContentSize() == 0 || d.ContentSize() > 4096 || !bytes.Contains(out, []byte(want)) {
			t.Errorf("content of %d bytes, want %q in:\n%s", d.ContentSize(), want, out)
		}
	}

	// A stream needs 2 blocks, and 4 for a reliable result.
	mzFail(t, dir, "too small for 2 blocks", "dict", "build", "x.json")
	mzFail(t, dir, "-bs out of range", "dict", "build", "-bs", "4K", "-size", "4K", "x.json")
	out = mzOK(t, dir, "dict", "build", "-bs", "128K", "-size", "4K", "-o", "w.mzd", "x.json")
	if !bytes.Contains(out, []byte("has only 3 blocks of 126976 bytes, so the result is noisy")) {
		t.Errorf("no warning in:\n%s", out)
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
	testWriteFiles(t, dir, map[string][]byte{"f": file})
	// The first 400 bytes of blocks of 1000, the last of 300, spread evenly within a budget of 2000 bytes.
	// They are read in the order of the pieces, after one another in one buffer.
	files := []string{filepath.Join(dir, "f")}
	pieces := dictPieces(files, 1000, 400, 2000, 0)
	samples := readSamples(files, holdOut(pieces))
	want := []int{2000, 6000, 10000, 4000, 8000}
	if len(samples) != len(want) {
		t.Fatalf("%d samples, want %d", len(samples), len(want))
	}
	for i, s := range samples {
		if off := want[i]; !bytes.Equal(s, file[off:min(off+400, len(file))]) {
			t.Errorf("sample %d starts at %d with %d bytes, want %d", i, binary.LittleEndian.Uint32(s), len(s), off)
		}
		if i > 0 && &samples[i-1][:len(samples[i-1])+1][len(samples[i-1])] != &s[0] {
			t.Errorf("sample %d doesn't follow sample %d in memory", i, i-1)
		}
	}

	// A quarter of the samples, rounded up, is held out: the samples at the centres of equal spans.
	for _, tc := range []struct {
		n    int
		held []int
	}{{2, []int{1}}, {3, []int{1}}, {4, []int{2}}, {5, []int{1, 3}}, {8, []int{2, 6}}, {12, []int{2, 6, 10}}} {
		var in [][]byte
		for i := range tc.n {
			in = append(in, []byte{byte(i)})
		}
		var got []int
		for _, s := range holdOut(in) {
			got = append(got, int(s[0]))
		}
		train := slices.DeleteFunc(slices.Clone(got), func(i int) bool { return slices.Contains(tc.held, i) })
		if !slices.Equal(got, append(train, tc.held...)) || len(train) != tc.n*3/4 || !slices.IsSorted(train) {
			t.Errorf("%d samples: order %v, want %v held out", tc.n, got, tc.held)
		}
	}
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
	testWriteFiles(t, dir, map[string][]byte{"p.mzd": phrased, "c.mzd": plain.Bytes(), "bad.mzd": append(slices.Clone(phrased), 0)})
	out := mzOK(t, dir, "dict", "info", "p.mzd", "c.mzd")
	for _, want := range []string{
		fmt.Sprintf("p.mzd:\n  ID:           %s\n  Size:         %d bytes\n  Content:      17 bytes\n  Repeat:       3\n"+
			"  Tables:       none\n  Phrase book:  2 entries, 5 bytes\n  Valid:        yes\n", dictIDString(binary.LittleEndian.Uint64(phrased)), len(phrased)),
		fmt.Sprintf("c.mzd:\n  ID:           %s\n  Size:         %d bytes\n  Content:      17 bytes\n  Repeat:       none\n"+
			"  Tables:       none\n  Phrase book:  none\n  Valid:        yes\n", dictIDString(plain.ID()), len(plain.Bytes())),
	} {
		if !bytes.Contains(out, []byte(want)) {
			t.Errorf("want:\n%s\nin:\n%s", want, out)
		}
	}
	mzFail(t, dir, fmt.Sprintf("bad.mzd:\n  ID:           %s\n  Size:         %d bytes\n  Valid:        no, minlz: corrupt input",
		dictIDString(binary.LittleEndian.Uint64(phrased)), len(phrased)+1), "dict", "info", "c.mzd", "bad.mzd")
}

// TestDictInfoShow checks the parts that mz dict info -show shows: the content with its repeat position,
// the phrase book and the dictionary tables.
func TestDictInfoShow(t *testing.T) {
	// Code lengths of the tokens, of 2 literal lengths, and of the literals, ' ' shortest,
	// then delta class lengths of the literals that give each value 8 bits: 8, 7, ..., 1 for the classes
	// of 1, 2, 4, ..., 128 values, and 8 for the class of 128.
	tok, ll, lit := testTokenLens(), [256]uint8{1: 1, 2: 1}, [256]uint8{}
	for v := range lit {
		switch {
		case v == ' ':
			lit[v] = 2
		case v >= 'a' && v <= 'p':
			lit[v] = 6
		case v <= 0x10:
			lit[v] = 8
		default:
			lit[v] = 9
		}
	}
	tables := slices.Concat([]byte{1, 1, 0, 0, 2, 2}, nibbles(tok[:200]), []byte{2}, nibbles(ll[:34]), []byte{2}, nibbles(lit[:]),
		[]byte{4, 0x78, 0x56, 0x34, 0x12, 0x08})
	content := "abcdefghijklmnopqrstuvwxyz0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ+/" + "say \"hi\"\n\x00\xff\xc3\xa9 end"
	d := testStatsDict(t, 68, tables, []string{"", "ab", "q\"uote", "line\n", "\xff"}, content)
	dir := t.TempDir()
	testWriteFiles(t, dir, map[string][]byte{"d.mzd": d.Bytes()})

	summary := fmt.Sprintf("d.mzd:\n  ID:           %s\n  Size:         %d bytes\n  Content:      81 bytes\n  Repeat:       68\n"+
		"  Tables:       1 tokens, 1 literal lengths, 0 offset symbols, 0 escapes, 2 literals\n"+
		"  Phrase book:  5 entries, 14 bytes\n  Valid:        yes\n", dictIDString(d.ID()), len(d.Bytes()))
	contentLines := []string{
		"",
		"  Content, 64 bytes per line:",
		`         0  "abcdefghijklmnopqrstuvwxyz0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ+/"`,
		`        64  "say \"hi\"\n\x00\xffé end"`,
		`                 ^ repeat position 68`,
	}
	phraseLines := []string{
		"",
		"  Phrase book, entries in their order:",
		"     Entry Length  Text",
		`         0      0  ""`,
		`         1      2  "ab"`,
		`         2      6  "q\"uote"`,
		`         3      5  "line\n"`,
		`         4      1  "\xff"`,
	}
	tableLines := []string{
		"",
		"  Tables, values by the bits of their codes:",
		"    tokens 0: code lengths, 168 values",
		"       7 bits, 88 values: 0-87",
		"       8 bits, 80 values: 88-136, 138, 140, 142, 144, 146, 148, 150, 152, 154, 156, 158, 160, 162,",
		"                          164, 166, 168, 170, 172, 174, 176, 178, 180, 182, 184, 186, 188, 190, 192,",
		"                          194, 196, 198",
		"    literal lengths 0: code lengths, 2 values",
		"      1:1 2:1",
		"    literals 0: code lengths, 256 values",
		"       2 bits, 1 value: ' '",
		"       6 bits, 16 values: 'a'-'p'",
		"       8 bits, 17 values: 0x00-0x10",
		"       9 bits, 222 values: 0x11-0x1f, '!'-'`', 'q'-0xff",
		"    literals 1: delta class lengths, 256 values",
		"       8 bits, 256 values: 0-255",
	}
	lines := func(l ...[]string) string { return strings.Join(slices.Concat(l...), "\n") + "\n" }
	for _, tc := range []struct {
		args []string
		want string
	}{
		{nil, summary},
		{[]string{"-show", "all"}, summary + lines(contentLines, phraseLines, tableLines)},
		{[]string{"-show", "tables,content"}, summary + lines(contentLines, tableLines)},
		{[]string{"-show", "phrases", "-n", "2"}, summary + lines(phraseLines[:5], []string{"    ... 3 more entries"})},
		{[]string{"-show", "content", "-n", "1"}, summary + lines(contentLines[:3], []string{"    ... 1 more line"})},
		{[]string{"-show", "content", "-hex"}, summary + lines([]string{
			"",
			"  Content:",
			"    00000000  61 62 63 64 65 66 67 68  69 6a 6b 6c 6d 6e 6f 70  |abcdefghijklmnop|",
			"    00000010  71 72 73 74 75 76 77 78  79 7a 30 31 32 33 34 35  |qrstuvwxyz012345|",
			"    00000020  36 37 38 39 41 42 43 44  45 46 47 48 49 4a 4b 4c  |6789ABCDEFGHIJKL|",
			"    00000030  4d 4e 4f 50 51 52 53 54  55 56 57 58 59 5a 2b 2f  |MNOPQRSTUVWXYZ+/|",
			`    00000040  73 61 79 20 22 68 69 22  0a 00 ff c3 a9 20 65 6e  |say "hi"..... en|`,
			"                          ^ repeat position 68",
			"    00000050  64                                                |d|",
		})},
	} {
		// The dictionary is in the current directory, so its name in the output is the same on all systems.
		if out := mzOK(t, dir, append(append([]string{"dict", "info"}, tc.args...), "d.mzd")...); string(out) != tc.want {
			t.Errorf("%v:\n%s\nwant:\n%s", tc.args, out, tc.want)
		}
	}
	mzFail(t, dir, `unknown -show part "phrase"`, "dict", "info", "-show", "phrase", "d.mzd")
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
			testFileIs(t, dir, dictFileName(tc.want.ID()), tc.want.Bytes())
			mzOK(t, dir, slices.Concat([]string{"dict", "convert", "-q", "-o", "out"}, tc.args, []string{"in"})...)
			testFileIs(t, dir, "out", tc.want.Bytes())
		})
	}

	dir := t.TempDir()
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
			if byID != errors.Is(err, minlz.ErrDictMissing) || !byID && !bytes.Equal(got, data) {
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
		})
	}
	// -dict comes first.
	testWriteFiles(t, dir, map[string][]byte{filepath.Join("in", file): other.Bytes()})
	mzFail(t, dir, "has the ID "+dictIDString(other.ID()), "d", "-o", "y", "in/s.mz")
	mzOK(t, dir, "d", "-q", "-dict", "d.mzd", "-o", "y", "in/s.mz")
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

	mzFail(t, dir, "exists", "dict", "extract", "-safe", "cat.mz")
	testWriteFiles(t, dir, map[string][]byte{"out/f": nil})
	mzOK(t, dir, "dict", "extract", "-q", "-o", "out", "cat.mz")
	testFileIs(t, dir, filepath.Join("out", dictFileName(dicts[1].ID())), dicts[1].Bytes())
	mzFail(t, dir, "is not a MinLZ stream", "dict", "extract", "y")
	mzFail(t, dir, "cut1.mz: unexpected EOF", "dict", "extract", "-o", "out", "cut1.mz")
	mzFail(t, dir, "cut2.mz: unexpected EOF", "dict", "extract", "-o", "out", "cut2.mz")
}
