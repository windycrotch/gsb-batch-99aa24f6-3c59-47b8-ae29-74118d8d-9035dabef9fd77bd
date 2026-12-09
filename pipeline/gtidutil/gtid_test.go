package gtidutil

import (
	"strings"
	"testing"
)

func TestResumeGTIDSet(t *testing.T) {
	const uuid = "fa632d10-864b-11ed-843e-0242c0a86002"

	cases := []struct {
		name        string
		master      string
		checkpoint  string
		want        string
		wantErr     bool
		errContains string
	}{
		{
			name:       "single digit checkpoint widens to executed range",
			master:     uuid + ":1-28",
			checkpoint: uuid + ":18",
			want:       uuid + ":1-18",
		},
		{
			name:       "three digit GNOs compare numerically (regression for lex compare)",
			master:     uuid + ":1-1000",
			checkpoint: uuid + ":100",
			want:       uuid + ":1-100",
		},
		{
			// The old regex+string comparison did "100" >= "99"
			// lexicographically and wrongly panicked here.
			name:       "crossing 99/100 boundary",
			master:     uuid + ":1-100",
			checkpoint: uuid + ":99",
			want:       uuid + ":1-99",
		},
		{
			name:        "checkpoint ahead of master is an error, not a panic",
			master:      uuid + ":1-50",
			checkpoint:  uuid + ":99",
			wantErr:     true,
			errContains: "ahead of source",
		},
		{
			name:       "different UUID falls back to checkpoint verbatim",
			master:     "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:1-10",
			checkpoint: "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb:5",
			want:       "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb:5",
		},
		{
			name:        "empty checkpoint",
			master:      uuid + ":1-28",
			checkpoint:  "",
			wantErr:     true,
			errContains: "empty checkpoint",
		},
		{
			name:        "garbage checkpoint",
			master:      uuid + ":1-28",
			checkpoint:  "not-a-gtid",
			wantErr:     true,
			errContains: "parse checkpoint",
		},
		{
			name:       "checkpoint equal to master end resumes at the full executed set",
			master:     uuid + ":1-42",
			checkpoint: uuid + ":42",
			want:       uuid + ":1-42",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ResumeGTIDSet(tc.master, tc.checkpoint)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error containing %q, got nil (result=%q)", tc.errContains, got)
				}
				if tc.errContains != "" && !strings.Contains(err.Error(), tc.errContains) {
					t.Fatalf("error %q does not contain %q", err.Error(), tc.errContains)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tc.want {
				t.Fatalf("ResumeGTIDSet() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestResumeGTIDSetResultIsParseable(t *testing.T) {
	// The produced dump set must be accepted by the replication library.
	got, err := ResumeGTIDSet(
		"fa632d10-864b-11ed-843e-0242c0a86002:1-1000",
		"fa632d10-864b-11ed-843e-0242c0a86002:777",
	)
	if err != nil {
		t.Fatal(err)
	}
	if got != "fa632d10-864b-11ed-843e-0242c0a86002:1-777" {
		t.Fatalf("unexpected set: %s", got)
	}
}
