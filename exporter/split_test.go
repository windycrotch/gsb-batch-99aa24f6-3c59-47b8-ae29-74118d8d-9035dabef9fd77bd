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

package exporter

import "testing"

func TestSplitStatsAndCount(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		input     string
		wantCount string
		wantStats string
	}{
		{
			name: "standard combined output with trailing newline",
			input: "cpu=0   \tfound=13 invalid=11258 search_restart=76531\n" +
				"cpu=1   \tfound=6 invalid=10298 search_restart=64577\n" +
				"434\n",
			wantCount: "434",
			wantStats: "cpu=0   \tfound=13 invalid=11258 search_restart=76531\n" +
				"cpu=1   \tfound=6 invalid=10298 search_restart=64577",
		},
		{
			name:      "count without trailing newline",
			input:     "cpu=0 found=1\n7\n",
			wantCount: "7",
			wantStats: "cpu=0 found=1",
		},
		{
			name:      "whitespace around count is trimmed",
			input:     "cpu=0 found=1\n  99  \n",
			wantCount: "99",
			wantStats: "cpu=0 found=1",
		},
		{
			name:      "missing count yields empty count and full output as stats",
			input:     "cpu=0 found=1\ncpu=1 found=2\n",
			wantCount: "",
			wantStats: "cpu=0 found=1\ncpu=1 found=2\n",
		},
		{
			name:      "last non-numeric line is not treated as count",
			input:     "cpu=0 found=1\nsome warning text\n",
			wantCount: "",
			wantStats: "cpu=0 found=1\nsome warning text\n",
		},
		{
			name:      "empty input",
			input:     "",
			wantCount: "",
			wantStats: "",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			stats, count := splitStatsAndCount([]byte(tc.input))

			if count != tc.wantCount {
				t.Errorf("count = %q, want %q", count, tc.wantCount)
			}

			if string(stats) != tc.wantStats {
				t.Errorf("stats = %q, want %q", stats, tc.wantStats)
			}
		})
	}
}

func TestIsDigits(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		in   string
		want bool
	}{
		{"0", true},
		{"434", true},
		{"", false},
		{"12a", false},
		{" 12", false},
		{"-5", false},
	} {
		if got := isDigits([]byte(tc.in)); got != tc.want {
			t.Errorf("isDigits(%q) = %v, want %v", tc.in, got, tc.want)
		}
	}
}
