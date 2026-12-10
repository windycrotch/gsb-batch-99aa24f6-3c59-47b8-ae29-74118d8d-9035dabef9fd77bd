//    This file is part of conntrack-stats-exporter.
//
//    conntrack-stats-exporter is free software: you can redistribute it and/or
//    modify it under the terms of the GNU General Public License as published
//    by the Free Software Foundation, either version 3 of the License, or (at
//    your option) any later version.
//
//    conntrack-stats-exporter is distributed in the hope that it will be
//    useful, but WITHOUT ANY WARRANTY; without even the implied warranty of
//    MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the GNU General
//    Public License for more details.
//
//    You should have received a copy of the GNU General Public License along
//    with conntrack-stats-exporter.  If not, see
//    <http://www.gnu.org/licenses/>.

package main_test

import (
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
)

var (
	rootMockOnce sync.Once
	rootMockBin  string
	rootMockErr  error
)

// installMockOnPath builds the mock conntrack tool and installs it as
// "conntrack" inside a private temp directory that is prepended to PATH for
// the test process (and the exported server binary it spawns).
func installMockOnPath(t testing.TB) string {
	t.Helper()

	rootMockOnce.Do(func() {
		_, thisFile, _, ok := runtime.Caller(0)
		if !ok {
			rootMockErr = errString("cannot resolve test source path")

			return
		}

		root := filepath.Dir(thisFile)

		dir, err := os.MkdirTemp("", "conntrack-mock-integ-")
		if err != nil {
			rootMockErr = err

			return
		}

		binary := filepath.Join(dir, "mockconntrack"+exeSuffix())

		cmd := exec.Command("go", "build", "-o", binary, "./exporter/internal/mocktool/mockconntrack")
		cmd.Dir = root

		if out, err := cmd.CombinedOutput(); err != nil {
			rootMockErr = &buildError{err: err, out: out}

			return
		}

		rootMockBin = binary
	})

	if rootMockErr != nil {
		t.Fatal(rootMockErr)
	}

	dir := t.TempDir()
	installed := filepath.Join(dir, "conntrack"+exeSuffix())

	if err := copyBinary(rootMockBin, installed); err != nil {
		t.Fatal(err)
	}

	prependPath(t, dir)

	return dir
}

// prependPath puts dir at the front of PATH for the duration of the test.
func prependPath(t testing.TB, dir string) {
	t.Helper()

	sep := string(os.PathListSeparator)
	if existing, ok := os.LookupEnv("PATH"); ok {
		t.Setenv("PATH", dir+sep+existing)
	} else {
		t.Setenv("PATH", dir)
	}
}

func copyBinary(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()

	out, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o755)
	if err != nil {
		return err
	}
	defer out.Close()

	_, err = io.Copy(out, in)

	return err
}

type buildError struct {
	err error
	out []byte
}

func (b *buildError) Error() string { return b.err.Error() + ": " + string(b.out) }

type errString string

func (e errString) Error() string { return string(e) }
