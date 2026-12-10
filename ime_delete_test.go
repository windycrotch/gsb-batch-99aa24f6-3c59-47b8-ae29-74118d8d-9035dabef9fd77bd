// Copyright 2026 The gogpu Authors
// SPDX-License-Identifier: MIT

package gpucontext

import (
	"testing"
	"unicode/utf8"
)

func TestIMEFieldBufferRejectsInvalidConstruction(t *testing.T) {
	// 你 occupies bytes 1-3; byte 2 is a continuation byte and therefore a
	// mid-rune offset, while byte 1 is the rune's (valid) start boundary.
	b := NewIMEFieldBuffer("A你B", 2)
	if got := b.Text(); got != "" {
		t.Fatalf("buffer with a mid-rune cursor must stay empty, got %q", got)
	}
	if b.Cursor() != 0 || b.Anchor() != 0 {
		t.Fatal("rejected construction must leave zero offsets")
	}

	// Invalid UTF-8 text is rejected.
	b = NewIMEFieldBuffer("a\xffb", 1)
	if got := b.Text(); got != "" {
		t.Fatalf("buffer with invalid UTF-8 must stay empty, got %q", got)
	}

	// Valid construction keeps the offsets.
	b = NewIMEFieldBuffer("A你B", 4) // boundary between 你 and B.
	if b.Text() != "A你B" || b.Cursor() != 4 || b.Anchor() != 4 {
		t.Fatalf("valid buffer = %q cursor=%d anchor=%d", b.Text(), b.Cursor(), b.Anchor())
	}
}

func TestIMEFieldBufferSetTextValidation(t *testing.T) {
	b := NewIMEFieldBuffer("abc", 3)
	if !b.SetText("你好", 3, 3) {
		t.Fatal("a valid boundary replacement must be accepted")
	}
	if b.SetText("你好", 2, 2) {
		t.Fatal("a continuation-byte cursor must be rejected")
	}
	if b.Text() != "你好" || b.Cursor() != 3 {
		t.Fatal("rejected SetText must leave the previous contents")
	}
	if b.SetText("a\xff", 1, 1) {
		t.Fatal("invalid UTF-8 must be rejected")
	}
	// A negative anchor collapses onto the cursor.
	if !b.SetText("xyz", 2, -1) {
		t.Fatal("negative anchor should be treated as collapsed")
	}
	if b.Anchor() != 2 || b.Cursor() != 2 {
		t.Fatalf("anchor/cursor = %d/%d, want 2/2", b.Anchor(), b.Cursor())
	}
}

func TestDeleteSurroundingUsesUTF8ByteCounts(t *testing.T) {
	// "A你B世界": A(1) 你(3) B(1) 世(3) 界(3) = 11 bytes. Cursor between B and
	// 世, i.e. offset 5.
	b := NewIMEFieldBuffer("A你B世界", 5)

	// Delete the 3 bytes of 你 *before* the cursor (skipping B) is impossible
	// from the cursor: deleting 4 bytes before removes B+你 and must succeed as
	// a byte-counted deletion ending on the A/你 boundary.
	if !b.DeleteSurrounding(IMEDeleteSurroundingEvent{Before: 4, After: 0}) {
		t.Fatal("deleting B and 你 (4 bytes) must succeed")
	}
	if got := b.Text(); got != "A世界" {
		t.Fatalf("text after byte deletion = %q, want A世界", got)
	}
	if b.Cursor() != 1 || b.Anchor() != 1 {
		t.Fatalf("cursor must converge to the cut point, got cursor=%d anchor=%d", b.Cursor(), b.Anchor())
	}
	if !utf8.ValidString(b.Text()) {
		t.Fatal("the re-published text must be valid UTF-8")
	}
}

func TestDeleteSurroundingBothSides(t *testing.T) {
	// Cursor inside "a你Xbcd" right after X: text = a(1) 你(3) X(1) b(1) c(1) d(1),
	// cursor offset 5. Before=4 removes 你+X, After=2 removes b+c.
	b := NewIMEFieldBuffer("a你Xbcd", 5)
	if !b.DeleteSurrounding(IMEDeleteSurroundingEvent{Before: 4, After: 2}) {
		t.Fatal("deletion on both sides must succeed")
	}
	if got := b.Text(); got != "ad" {
		t.Fatalf("text = %q, want ad", got)
	}
	if b.Cursor() != 1 {
		t.Fatalf("cursor must converge to %d, got %d", 1, b.Cursor())
	}
	surrounding := b.SurroundingText()
	if !surrounding.IsValid() {
		t.Fatal("re-published surrounding text must validate")
	}
}

func TestDeleteSurroundingRejectsRuneCutting(t *testing.T) {
	// Cursor after 你: "A你B" cursor 4. Deleting 1 byte before starts inside 你.
	b := NewIMEFieldBuffer("A你B", 4)
	if b.DeleteSurrounding(IMEDeleteSurroundingEvent{Before: 1, After: 0}) {
		t.Fatal("deleting one byte of a three-byte rune must be rejected")
	}
	if got := b.Text(); got != "A你B" {
		t.Fatalf("a rejected deletion must leave the buffer untouched, got %q", got)
	}
	if b.Cursor() != 4 {
		t.Fatal("a rejected deletion must not move the cursor")
	}

	// Deleting one byte after the cursor lands inside B only if B is multibyte;
	// use 你 after the cursor instead: "A你", cursor 1, After=1 starts inside 你.
	b = NewIMEFieldBuffer("A你", 1)
	if b.DeleteSurrounding(IMEDeleteSurroundingEvent{Before: 0, After: 1}) {
		t.Fatal("deleting one byte into a multibyte rune after the cursor must be rejected")
	}
	if got := b.Text(); got != "A你" {
		t.Fatalf("rejected after-deletion must not modify text, got %q", got)
	}

	// Two-byte deletions are just as invalid as one-byte ones: any count that
	// ends inside a rune cuts it. "A你B", cursor 4: Before=2 leaves start at 2,
	// a continuation byte of 你.
	b = NewIMEFieldBuffer("A你B", 4)
	if b.DeleteSurrounding(IMEDeleteSurroundingEvent{Before: 2, After: 0}) {
		t.Fatal("deleting two bytes that end inside a rune must be rejected")
	}
}

func TestDeleteSurroundingWholeRuneSpansAreAccepted(t *testing.T) {
	// "A你B世界" boundaries: 0(A) 1(你) 4(B) 5(世) 8(界); cursor 5.
	// Before=4 spans B (byte 4) plus the whole 你 rune (bytes 1-3): start lands
	// on 你's leading byte, a valid boundary even though the rune is deleted.
	b := NewIMEFieldBuffer("A你B世界", 5)
	if !b.DeleteSurrounding(IMEDeleteSurroundingEvent{Before: 4, After: 0}) {
		t.Fatal("deleting whole runes ending at the cursor must succeed")
	}
	if got := b.Text(); got != "A世界" {
		t.Fatalf("text = %q, want A世界", got)
	}
	if b.Cursor() != 1 {
		t.Fatalf("cursor must converge to 1, got %d", b.Cursor())
	}

	// After=3 from the original cursor removes the whole 世 rune (bytes 5-7);
	// end lands on 界's leading byte at offset 8.
	b = NewIMEFieldBuffer("A你B世界", 5)
	if !b.DeleteSurrounding(IMEDeleteSurroundingEvent{Before: 0, After: 3}) {
		t.Fatal("deleting a whole three-byte rune after the cursor must succeed")
	}
	if got := b.Text(); got != "A你B界" {
		t.Fatalf("text = %q, want A你B界", got)
	}
	if b.Cursor() != 5 || b.Anchor() != 5 {
		t.Fatal("the cursor must not move when only after-text is deleted")
	}

	// A rune directly adjacent to the cursor: "A你", cursor 4, Before=3
	// removes 你 alone and leaves A.
	b = NewIMEFieldBuffer("A你", 4)
	if !b.DeleteSurrounding(IMEDeleteSurroundingEvent{Before: 3, After: 0}) {
		t.Fatal("deleting the rune immediately before the cursor must succeed")
	}
	if got := b.Text(); got != "A" || b.Cursor() != 1 {
		t.Fatalf("text=%q cursor=%d, want A / 1", b.Text(), b.Cursor())
	}
}

func TestDeleteSurroundingRejectsOutOfRangeAndNegative(t *testing.T) {
	b := NewIMEFieldBuffer("你好", 3) // cursor between the two runes.
	cases := []IMEDeleteSurroundingEvent{
		{Before: 4, After: 0}, // only 3 bytes before.
		{Before: 0, After: 4}, // only 3 bytes after.
		{Before: -1, After: 0},
		{Before: 0, After: -1},
	}
	for i, event := range cases {
		if b.DeleteSurrounding(event) {
			t.Fatalf("case %d: %+v must be rejected", i, event)
		}
	}
	if got := b.Text(); got != "你好" || b.Cursor() != 3 {
		t.Fatalf("buffer changed after rejected requests: %q cursor=%d", b.Text(), b.Cursor())
	}
}

func TestDeleteSurroundingEmptyRequestsAreNoOp(t *testing.T) {
	b := NewIMEFieldBuffer("A你B", 4)
	if !b.DeleteSurrounding(IMEDeleteSurroundingEvent{Before: 0, After: 0}) {
		t.Fatal("a zero-length deletion is valid")
	}
	if b.Text() != "A你B" || b.Cursor() != 4 {
		t.Fatal("a zero-length deletion must change nothing")
	}

	empty := NewIMEFieldBuffer("", 0)
	if !empty.DeleteSurrounding(IMEDeleteSurroundingEvent{Before: 0, After: 0}) {
		t.Fatal("zero-length deletion on an empty buffer must work")
	}
}

func TestSessionApplyDeleteSurroundingTargetsFocusedField(t *testing.T) {
	// "A你B世界", cursor at 5 (between B and 世). Before=4 removes B+你;
	// After=3 removes 世, leaving "A界".
	s := NewIMECompositionSession()
	field1 := NewIMEFieldBuffer("A你B世界", 5)
	field2 := NewIMEFieldBuffer("foo", 3)
	s.RegisterField(1, field1)
	s.RegisterField(2, field2)

	s.FocusField(1)
	if !s.ApplyDeleteSurrounding(IMEDeleteSurroundingEvent{Before: 4, After: 3}) {
		t.Fatal("the focused field's buffer must accept a valid byte deletion")
	}
	if got := field1.Text(); got != "A界" {
		t.Fatalf("focused field text = %q, want A界", got)
	}
	if got := field1.Cursor(); got != 1 {
		t.Fatalf("focused field cursor = %d, want 1", got)
	}
	if got := field2.Text(); got != "foo" {
		t.Fatalf("the unfocused field must be untouched, got %q", got)
	}

	// Invalid events are refused.
	if s.ApplyDeleteSurrounding(IMEDeleteSurroundingEvent{Before: -1}) {
		t.Fatal("negative deletion must be refused")
	}

	// With no focused field the request has no target.
	s.Blur()
	if s.ApplyDeleteSurrounding(IMEDeleteSurroundingEvent{Before: 1}) {
		t.Fatal("delete-surrounding while disabled must be refused")
	}

	// A focused field without a registered buffer is refused, not a panic.
	s.FocusField(42)
	if s.ApplyDeleteSurrounding(IMEDeleteSurroundingEvent{Before: 1}) {
		t.Fatal("an unregistered field must be refused")
	}
}

func TestDeleteSurroundingDefendsAgainstCorruptedBuffer(t *testing.T) {
	// A buffer only reachable through validated constructors can never be
	// invalid, but the final utf8.ValidString guard must still refuse to
	// publish corrupted text if one is ever produced internally.
	b := NewIMEFieldBuffer("abc", 2)
	b.mu.Lock()
	b.text = "a\xffc"
	b.mu.Unlock()
	if b.DeleteSurrounding(IMEDeleteSurroundingEvent{Before: 0, After: 0}) {
		t.Fatal("a zero-length deletion on corrupted text must still fail the validity guard")
	}
}

func TestSessionRegisterFieldNilIsIgnored(t *testing.T) {
	s := NewIMECompositionSession()
	s.RegisterField(1, NewIMEFieldBuffer("abc", 3))
	s.RegisterField(1, nil) // must not replace the existing buffer with nothing.
	s.FocusField(1)
	if !s.ApplyDeleteSurrounding(IMEDeleteSurroundingEvent{Before: 1, After: 0}) {
		t.Fatal("the original buffer must remain registered after a nil registration")
	}
}

func TestSessionSurroundingTextRoundTrip(t *testing.T) {
	// "にほんご" = four 3-byte runes; cursor 6 sits between ほ (bytes 3-5)
	// and ん (bytes 6-8). Before=3 removes ほ, After=3 removes ん, leaving
	// に + ご with the cursor converged onto offset 3.
	b := NewIMEFieldBuffer("にほんご", 6)
	surrounding := b.SurroundingText()
	if !surrounding.IsValid() || surrounding.Cursor != 6 || surrounding.Anchor != 6 {
		t.Fatalf("surrounding text = %+v", surrounding)
	}
	// The published payload is exactly what IMEController.SetIMESurroundingText
	// accepts, and a deletion followed by a re-publish stays valid.
	if !b.DeleteSurrounding(IMEDeleteSurroundingEvent{Before: 3, After: 3}) {
		t.Fatal("deleting one rune on each side of the cursor must succeed")
	}
	again := b.SurroundingText()
	if !again.IsValid() || again.Text != "にご" || again.Cursor != 3 {
		t.Fatalf("re-published surrounding text = %+v, want text にご cursor 3", again)
	}
}
