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

// Command mockconntrack is a deterministic, in-process-subprocess replacement
// for the real conntrack-tools binary.  The test suite installs a compiled
// copy as "conntrack" on PATH, so the exporter's exec.Command calls exercise
// the full process lifecycle (start, context kill, exit-code handling) without
// touching the kernel or the network.
//
// Behavior is driven entirely by environment variables so that tests can
// reconfigure the tool between runs without rebuilding it:
//
//	CONNTRACK_MOCK_SLEEP       duration to sleep before doing anything
//	CONNTRACK_MOCK_KAPUTT      "true" makes every invocation fail
//	CONNTRACK_MOCK_EXIT_CODE   exit code used in kaputt mode (default 1)
//	CONNTRACK_MOCK_ISSUE19     "true" emits the 16-CPU issue-19 fixture
//	CONNTRACK_MOCK_STALL       duration after which the tool ignores ordinary
//	                           cancellation and keeps running, to prove the
//	                           exporter force-kills unkillable-on-SIGTERM peers
//
// The output fixtures are byte-identical to exporter/conntrack_mock.sh.
package main

import (
	"fmt"
	"os"
	"strconv"
	"time"
)

func main() {
	if sleep := os.Getenv("CONNTRACK_MOCK_SLEEP"); sleep != "" {
		// time.Sleep honors the process context kill performed by the exporter
		// via Cmd.Cancel; a killed process simply terminates here.
		time.Sleep(mustDuration(sleep))
	}

	if os.Getenv("CONNTRACK_MOCK_KAPUTT") == "true" {
		fmt.Fprintln(os.Stdout, "kaputt")

		code := 1
		if raw := os.Getenv("CONNTRACK_MOCK_EXIT_CODE"); raw != "" {
			code = mustInt(raw)
		}

		os.Exit(code)
	}

	if stall := os.Getenv("CONNTRACK_MOCK_STALL"); stall != "" {
		// Simulate a wedged tool that does not react to the first termination
		// attempt.  The exporter's Cmd.WaitDelay forces a second, harder kill.
		time.Sleep(mustDuration(stall))
	}

	switch {
	case hasArg("--version"):
		fmt.Println("conntrack v0.0.0-mock (conntrack-stats-exporter)")
	case hasArg("--stats") && hasArg("--count"):
		// The exporter requests both operations in a single process.  Emit the
		// statistics block followed by the count on its own trailing line,
		// mirroring the real conntrack-tools output ordering.
		if os.Getenv("CONNTRACK_MOCK_ISSUE19") == "true" {
			fmt.Print(issue19Stats)
		} else {
			fmt.Print(defaultStats)
		}

		fmt.Println(434)
	case hasArg("--stats"):
		if os.Getenv("CONNTRACK_MOCK_ISSUE19") == "true" {
			fmt.Print(issue19Stats)
		} else {
			fmt.Print(defaultStats)
		}
	case hasArg("--count"):
		fmt.Println(434)
	default:
		fmt.Fprintf(os.Stderr, "Usage: %s [--stats|--count|--version]\n", os.Args[0])
		os.Exit(1)
	}
}

func hasArg(want string) bool {
	for _, a := range os.Args[1:] {
		if a == want {
			return true
		}
	}

	return false
}

func mustDuration(raw string) time.Duration {
	d, err := time.ParseDuration(raw)
	if err != nil {
		fmt.Fprintf(os.Stderr, "mockconntrack: bad duration %q: %v\n", raw, err)
		os.Exit(2)
	}

	return d
}

func mustInt(raw string) int {
	n, err := strconv.Atoi(raw)
	if err != nil {
		fmt.Fprintf(os.Stderr, "mockconntrack: bad int %q: %v\n", raw, err)
		os.Exit(2)
	}

	return n
}

const defaultStats = "cpu=0   \tfound=13 invalid=11258 insert=1 insert_failed=2 drop=3 early_drop=4 error=5 search_restart=76531\n" +
	"cpu=1   \tfound=6 invalid=10298 insert=6 insert_failed=7 drop=8 early_drop=9 error=10 search_restart=64577\n" +
	"cpu=2   \tfound=16 invalid=17439 insert=11 insert_failed=12 drop=13 early_drop=14 error=2 search_restart=75364\n" +
	"cpu=3   \tfound=15 invalid=12065 insert=0 insert_failed=0 drop=0 early_drop=0 error=0 search_restart=66740\n"

const issue19Stats = "cpu=0   \tfound=50 invalid=43271 ignore=26302191 insert=0 insert_failed=30 drop=30 early_drop=0 error=24 search_restart=1053423 \n" +
	"cpu=1   \tfound=28 invalid=29808 ignore=8379307 insert=0 insert_failed=9 drop=9 early_drop=0 error=5 search_restart=455902 \n" +
	"cpu=2   \tfound=32 invalid=31119 ignore=26088734 insert=0 insert_failed=5 drop=5 early_drop=0 error=25 search_restart=914079 \n" +
	"cpu=3   \tfound=20 invalid=31296 ignore=8265418 insert=0 insert_failed=1 drop=1 early_drop=0 error=23 search_restart=446014 \n" +
	"cpu=4   \tfound=19 invalid=30548 ignore=26002588 insert=0 insert_failed=2 drop=2 early_drop=0 error=22 search_restart=943922 \n" +
	"cpu=5   \tfound=20 invalid=30001 ignore=8340823 insert=0 insert_failed=2 drop=2 early_drop=0 error=13 search_restart=465287 \n" +
	"cpu=6   \tfound=37 invalid=31807 ignore=25968413 insert=0 insert_failed=16 drop=16 early_drop=0 error=23 search_restart=950686 \n" +
	"cpu=7   \tfound=22 invalid=29568 ignore=8430048 insert=0 insert_failed=1 drop=1 early_drop=0 error=9 search_restart=451268 \n" +
	"cpu=8   \tfound=13 invalid=31952 ignore=25949280 insert=0 insert_failed=1 drop=1 early_drop=0 error=27 search_restart=927906 \n" +
	"cpu=9   \tfound=43 invalid=42525 ignore=8652643 insert=0 insert_failed=17 drop=17 early_drop=0 error=30 search_restart=527808 \n" +
	"cpu=10  \tfound=32 invalid=44387 ignore=26330305 insert=0 insert_failed=32 drop=32 early_drop=0 error=28 search_restart=1025931\n" +
	"cpu=11  \tfound=41 invalid=42617 ignore=8881758 insert=0 insert_failed=53 drop=53 early_drop=0 error=17 search_restart=543103 \n" +
	"cpu=12  \tfound=50 invalid=43855 ignore=26362895 insert=0 insert_failed=37 drop=37 early_drop=0 error=34 search_restart=1009812 \n" +
	"cpu=13  \tfound=40 invalid=42069 ignore=8843429 insert=0 insert_failed=34 drop=34 early_drop=0 error=17 search_restart=543103 \n" +
	"cpu=14  \tfound=66 invalid=43443 ignore=26356212 insert=0 insert_failed=44 drop=44 early_drop=0 error=33 search_restart=1009081 \n" +
	"cpu=15  \tfound=49 invalid=42856 ignore=8764532 insert=0 insert_failed=34 drop=34 early_drop=0 error=32 search_restart=526916 \n"
