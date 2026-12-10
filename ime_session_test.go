// Copyright 2026 The gogpu Authors
// SPDX-License-Identifier: MIT

package gpucontext

import (
	"sync"
	"testing"
)

// recordingObserver records every lifecycle callback under its own lock so it
// can be driven from concurrent tests.
type recordingObserver struct {
	mu        sync.Mutex
	started   []int64
	updated   []observerUpdate
	committed []observerCommit
	canceled  []int64
	focus     []observerFocus
}

type observerUpdate struct {
	fieldID int64
	state   IMEState
}

type observerCommit struct {
	fieldID int64
	text    string
}

type observerFocus struct {
	fieldID           int64
	compositionActive bool
}

func (o *recordingObserver) IMECompositionStarted(fieldID int64) {
	o.mu.Lock()
	o.started = append(o.started, fieldID)
	o.mu.Unlock()
}

func (o *recordingObserver) IMECompositionUpdated(fieldID int64, state IMEState) {
	o.mu.Lock()
	o.updated = append(o.updated, observerUpdate{fieldID: fieldID, state: state})
	o.mu.Unlock()
}

func (o *recordingObserver) IMECompositionCommitted(fieldID int64, committed string) {
	o.mu.Lock()
	o.committed = append(o.committed, observerCommit{fieldID: fieldID, text: committed})
	o.mu.Unlock()
}

func (o *recordingObserver) IMECompositionCanceled(fieldID int64) {
	o.mu.Lock()
	o.canceled = append(o.canceled, fieldID)
	o.mu.Unlock()
}

func (o *recordingObserver) IMEFocusChanged(fieldID int64, compositionActive bool) {
	o.mu.Lock()
	o.focus = append(o.focus, observerFocus{fieldID: fieldID, compositionActive: compositionActive})
	o.mu.Unlock()
}

func (o *recordingObserver) counts() (started, updated, committed, canceled, focus int) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return len(o.started), len(o.updated), len(o.committed), len(o.canceled), len(o.focus)
}

func composingState(text string, cursorStart, cursorEnd, selStart, selEnd int) IMEState {
	return IMEState{
		Composing:       true,
		CompositionText: text,
		Cursor:          IMETextRange{Start: cursorStart, End: cursorEnd},
		Selection:       IMETextRange{Start: selStart, End: selEnd},
	}
}

func validJapaneseState() IMEState {
	// にほん = 9 bytes; cursor collapsed after the second rune (6),
	// selection covers the first rune [0,3).
	return composingState("にほん", 6, 6, 0, 3)
}

func TestSessionStartUpdateCommitLifecycle(t *testing.T) {
	s := NewIMECompositionSession()
	obs := &recordingObserver{}
	s.AddObserver(obs)

	if active := s.Active(); active {
		t.Fatal("a fresh session must not have an active composition")
	}
	if owner, ok := s.CompositionOwner(); ok || owner != -1 {
		t.Fatalf("fresh session owner = (%d,%v), want (-1,false)", owner, ok)
	}

	s.FocusField(1)
	epoch := s.Start(1, IMEState{})
	if epoch == 0 {
		t.Fatal("a start on the focused field must return a non-zero epoch")
	}
	if owner, ok := s.CompositionOwner(); !ok || owner != 1 {
		t.Fatalf("owner after start = (%d,%v), want (1,true)", owner, ok)
	}

	state := validJapaneseState()
	if !s.Update(1, epoch, state) {
		t.Fatal("a well-formed update on the active epoch must be accepted")
	}
	gotOwner, gotState, gotActive := s.Snapshot()
	if !gotActive || gotOwner != 1 || gotState != state {
		t.Fatalf("snapshot = (%d, %+v, %v), want (1, %+v, true)", gotOwner, gotState, gotActive, state)
	}

	committed := s.Commit(1)
	if committed != "にほん" {
		t.Fatalf("committed = %q, want にほん", committed)
	}
	if s.Active() {
		t.Fatal("the composition must be inactive after commit")
	}
	if owner, ok := s.CompositionOwner(); ok || owner != -1 {
		t.Fatalf("owner after commit = (%d,%v), want (-1,false)", owner, ok)
	}
	if _, state, active := s.Snapshot(); active || state != (IMEState{}) {
		t.Fatalf("state after commit = %+v active=%v, want zero state", state, active)
	}

	if n := len(obs.committed); n != 1 || obs.committed[0].text != "にほん" {
		t.Fatalf("commit notifications = %+v", obs.committed)
	}
}

func TestSessionCommitClearsState(t *testing.T) {
	s := NewIMECompositionSession()
	s.FocusField(7)
	epoch := s.Start(7, IMEState{})
	s.Update(7, epoch, validJapaneseState())
	s.Commit(7)

	// A later update stamped with the pre-commit epoch must be stale.
	if s.Update(7, epoch, validJapaneseState()) {
		t.Fatal("an update after commit must be rejected as stale")
	}
	if s.Active() {
		t.Fatal("a stale update must not revive a committed composition")
	}
	if _, state, _ := s.Snapshot(); state.CompositionText != "" {
		t.Fatalf("preedit leaked after commit: %+v", state)
	}
}

func TestSessionCancelNeverCommitsAndClearsState(t *testing.T) {
	s := NewIMECompositionSession()
	obs := &recordingObserver{}
	s.AddObserver(obs)

	s.FocusField(2)
	epoch := s.Start(2, IMEState{})
	s.Update(2, epoch, validJapaneseState())

	if !s.Cancel(2) {
		t.Fatal("cancel on the owning field must succeed")
	}
	if s.Active() {
		t.Fatal("the composition must be inactive after cancel")
	}
	if _, state, _ := s.Snapshot(); state != (IMEState{}) {
		t.Fatalf("canceled preedit must be cleared, got %+v", state)
	}
	if len(obs.committed) != 0 {
		t.Fatalf("cancel must not commit, got commits %+v", obs.committed)
	}
	if len(obs.canceled) != 1 || obs.canceled[0] != 2 {
		t.Fatalf("cancel notifications = %+v", obs.canceled)
	}

	// The canceled epoch can never be used to resurrect the composition.
	if s.Update(2, epoch, validJapaneseState()) {
		t.Fatal("an update after cancel must be rejected as stale")
	}
	// A second cancel is a no-op.
	if s.Cancel(2) {
		t.Fatal("canceling an inactive composition must report false")
	}
}

func TestSessionBlurDisablesAndCancelsWithoutCommit(t *testing.T) {
	s := NewIMECompositionSession()
	obs := &recordingObserver{}
	s.AddObserver(obs)

	s.FocusField(3)
	epoch := s.Start(3, IMEState{})
	s.Update(3, epoch, validJapaneseState())

	s.Blur()
	if _, ok := s.FocusedField(); ok {
		t.Fatal("no field may be focused after blur")
	}
	if s.Active() {
		t.Fatal("blur must end the composition")
	}
	if _, state, _ := s.Snapshot(); state != (IMEState{}) {
		t.Fatalf("preedit must be cleared on blur, got %+v", state)
	}
	if len(obs.committed) != 0 {
		t.Fatalf("blur must not commit preedit, got %+v", obs.committed)
	}
	lastFocus := obs.focus[len(obs.focus)-1]
	if lastFocus.fieldID != -1 || !lastFocus.compositionActive {
		t.Fatalf("blur focus event = %+v, want {-1 true}", lastFocus)
	}

	// While disabled, no composition can start or be updated.
	if got := s.Start(3, IMEState{}); got != 0 {
		t.Fatalf("start while disabled must return 0, got %d", got)
	}
	if s.Update(3, epoch, validJapaneseState()) {
		t.Fatal("update while disabled must be rejected")
	}
	if s.Active() {
		t.Fatal("disabled session must stay inactive")
	}
}

func TestSessionFocusSwitchCancelsOldComposition(t *testing.T) {
	s := NewIMECompositionSession()
	obs := &recordingObserver{}
	s.AddObserver(obs)

	s.FocusField(1)
	epoch1 := s.Start(1, IMEState{})
	s.Update(1, epoch1, validJapaneseState())

	// Switching fields cancels field 1 without committing and focuses field 2.
	s.FocusField(2)
	if owner, ok := s.CompositionOwner(); ok || owner != -1 {
		t.Fatalf("old composition must be gone after focus switch, got (%d,%v)", owner, ok)
	}
	if focused, ok := s.FocusedField(); !ok || focused != 2 {
		t.Fatalf("focused field = (%d,%v), want (2,true)", focused, ok)
	}
	if len(obs.committed) != 0 {
		t.Fatalf("focus switch must not commit, got %+v", obs.committed)
	}
	if len(obs.canceled) != 1 || obs.canceled[0] != 1 {
		t.Fatalf("old field cancel = %+v, want one cancel for field 1", obs.canceled)
	}

	// A late update from field 1, stamped with its old epoch, is stale.
	if s.Update(1, epoch1, validJapaneseState()) {
		t.Fatal("a late update from the old field must be rejected")
	}

	// Field 2 starts its own composition; field 1's preedit must never appear.
	epoch2 := s.Start(2, IMEState{})
	other := composingState("こんにちは", 3, 3, 0, 3)
	if !s.Update(2, epoch2, other) {
		t.Fatal("the new owner must accept updates")
	}
	owner, state, active := s.Snapshot()
	if !active || owner != 2 || state.CompositionText != "こんにちは" {
		t.Fatalf("new owner snapshot = (%d %+v %v)", owner, state, active)
	}
}

func TestSessionOnlyOneOwnerAtATime(t *testing.T) {
	s := NewIMECompositionSession()
	s.FocusField(1)
	epoch := s.Start(1, IMEState{})
	s.Update(1, epoch, validJapaneseState())

	// A start from an unfocused field must be refused even while a
	// composition is active elsewhere.
	if got := s.Start(99, IMEState{}); got != 0 {
		t.Fatalf("start on unfocused field must be refused, got epoch %d", got)
	}
	if owner, _ := s.CompositionOwner(); owner != 1 {
		t.Fatalf("owner changed to %d after a refused start", owner)
	}

	// Updates attributed to another field are rejected regardless of epoch.
	s.FocusField(2)
	epoch2 := s.Start(2, IMEState{})
	if s.Update(1, epoch2, validJapaneseState()) {
		t.Fatal("an update carrying the current epoch but a foreign field must be rejected")
	}
}

func TestSessionInvalidRangesAreDroppedNotClamped(t *testing.T) {
	s := NewIMECompositionSession()
	s.FocusField(1)
	epoch := s.Start(1, IMEState{})

	good := validJapaneseState()
	if !s.Update(1, epoch, good) {
		t.Fatal("the valid baseline update must be accepted")
	}

	// "にほん" is 9 bytes: each rune spans three, so byte 1 is a continuation
	// byte of に and an illegal mid-rune offset; the rune starts are 0, 3 and 6.
	invalidCases := map[string]IMEState{
		"cursor inside rune":        composingState("にほん", 1, 1, 0, 0),
		"selection inside rune":     composingState("にほん", 0, 0, 1, 3),
		"cursor past end":           composingState("にほん", 10, 10, 0, 0),
		"reversed cursor":           composingState("にほん", 6, 2, 0, 0),
		"negative cursor":           composingState("にほん", -1, 0, 0, 0),
		"selection past end":        composingState("にほん", 0, 0, 0, 10),
		"invalid utf8 preedit":      composingState("a\xffb", 1, 1, 0, 0),
		"not composing":             {Composing: false, CompositionText: "x", Cursor: IMETextRange{Start: 1, End: 1}},
		"hidden cursor invalid sel": {Composing: true, CompositionText: "にほん", Cursor: IMETextRange{Start: -1, End: -1}, Selection: IMETextRange{Start: 1, End: 3}},
	}
	for name, bad := range invalidCases {
		t.Run(name, func(t *testing.T) {
			if s.Update(1, epoch, bad) {
				t.Fatalf("%s: invalid update must be rejected", name)
			}
			_, state, active := s.Snapshot()
			if !active || state != good {
				t.Fatalf("%s: state changed to %+v; previous valid state must be retained", name, state)
			}
		})
	}

	// A hidden {-1,-1} cursor with otherwise valid ranges must be accepted.
	hidden := IMEState{
		Composing:       true,
		CompositionText: "にほん",
		Cursor:          IMETextRange{Start: -1, End: -1},
		Selection:       IMETextRange{Start: 0, End: 3},
	}
	if hidden.HasCursor() {
		t.Fatal("test setup: {-1,-1} must be a hidden cursor")
	}
	if !s.Update(1, epoch, hidden) {
		t.Fatal("a hidden-cursor state with valid ranges must be accepted")
	}
}

func TestSessionInvalidStartKeepsEmptyComposingState(t *testing.T) {
	s := NewIMECompositionSession()
	s.FocusField(1)
	bad := composingState("a\xffb", 1, 1, 0, 0)
	epoch := s.Start(1, bad)
	if epoch == 0 {
		t.Fatal("the start itself is valid even though its payload is not")
	}
	_, state, active := s.Snapshot()
	if !active || state.CompositionText != "" || !state.Composing {
		t.Fatalf("invalid start payload must yield an empty composing state, got %+v", state)
	}
}

func TestSessionEpochMonotonicAcrossLifecycle(t *testing.T) {
	s := NewIMECompositionSession()
	s.FocusField(1)

	e1 := s.Start(1, IMEState{})
	e2 := s.Start(1, IMEState{}) // restart on the same field must invalidate e1.
	if !(e2 > e1) {
		t.Fatalf("epochs must increase: %d then %d", e1, e2)
	}
	if s.Update(1, e1, validJapaneseState()) {
		t.Fatal("the first composition's updates must be stale after a restart")
	}
	if !s.Update(1, e2, validJapaneseState()) {
		t.Fatal("the current composition must accept its own updates")
	}

	s.Cancel(1)
	e3 := s.Start(1, IMEState{})
	if !(e3 > e2) {
		t.Fatalf("epoch after cancel/start must increase: %d then %d", e2, e3)
	}
}

func TestSessionCommitAndCancelOnForeignFieldAreRefused(t *testing.T) {
	s := NewIMECompositionSession()
	s.FocusField(1)
	epoch := s.Start(1, IMEState{})
	s.Update(1, epoch, validJapaneseState())

	if got := s.Commit(2); got != "" {
		t.Fatalf("commit from a foreign field must insert nothing, got %q", got)
	}
	if s.Cancel(2) {
		t.Fatal("cancel from a foreign field must be a no-op")
	}
	if !s.Active() {
		t.Fatal("the real composition must survive refused foreign lifecycle calls")
	}
	if got := s.Commit(1); got != "にほん" {
		t.Fatalf("the real owner still commits its text, got %q", got)
	}
}

func TestSessionCommitHiddenCursorAndEmptyPreedit(t *testing.T) {
	s := NewIMECompositionSession()
	s.FocusField(1)

	// A hidden-cursor composition still commits its text.
	hidden := IMEState{
		Composing:       true,
		CompositionText: "日本語",
		Cursor:          IMETextRange{Start: -1, End: -1},
		Selection:       IMETextRange{Start: 0, End: 0},
	}
	epoch := s.Start(1, hidden)
	if got := s.Commit(1); got != "日本語" {
		t.Fatalf("hidden-cursor commit = %q, want 日本語", got)
	}

	// A composition that never received an update commits an empty string
	// rather than panicking or leaving state behind.
	epoch = s.Start(1, IMEState{})
	if epoch == 0 {
		t.Fatal("a second start after commit must be accepted")
	}
	if got := s.Commit(1); got != "" {
		t.Fatalf("empty composition commit = %q, want empty string", got)
	}
	if s.Active() {
		t.Fatal("the empty composition must still be cleared after commit")
	}
}

func TestSessionLifecycleSequenceCancelBlurRefocusRestart(t *testing.T) {
	// The exact recovery path from the task: cancel, blur, re-focus and start
	// again must end in the last valid operation with no residual preedit.
	s := NewIMECompositionSession()
	obs := &recordingObserver{}
	s.AddObserver(obs)

	s.FocusField(1)
	e1 := s.Start(1, IMEState{})
	s.Update(1, e1, validJapaneseState())

	s.Cancel(1) // canceled, no commit.
	s.Blur()    // disabled; nothing to cancel now, no commit either.
	s.FocusField(1)
	e2 := s.Start(1, IMEState{}) // fresh generation.
	fresh := composingState("再開", 3, 3, 0, 3)
	if !s.Update(1, e2, fresh) {
		t.Fatal("the restarted composition must accept updates")
	}

	// The old epoch is dead even though the same field was re-focused.
	if s.Update(1, e1, validJapaneseState()) {
		t.Fatal("the pre-cancel epoch must remain stale after re-focus")
	}

	owner, state, active := s.Snapshot()
	if !active || owner != 1 || state.CompositionText != "再開" {
		t.Fatalf("final state = (%d %+v %v), want field 1 composing 再開", owner, state, active)
	}
	if len(obs.committed) != 0 {
		t.Fatalf("the whole cancel/blur path must not commit, got %+v", obs.committed)
	}
}

func TestSessionObserverRemove(t *testing.T) {
	s := NewIMECompositionSession()
	obs := &recordingObserver{}
	s.AddObserver(obs)
	if !s.RemoveObserver(obs) {
		t.Fatal("removing a registered observer must report true")
	}
	s.FocusField(1)
	s.Start(1, IMEState{})
	if n := len(obs.focus); n != 0 {
		t.Fatalf("removed observer must not be notified, got %d focus events", n)
	}
	if s.RemoveObserver(obs) {
		t.Fatal("removing an unregistered observer must report false")
	}
	// Nil observers are ignored.
	s.AddObserver(nil)
}

func TestSessionReentrantObserverDoesNotDeadlock(t *testing.T) {
	s := NewIMECompositionSession()
	s.AddObserver(&reentrantObserver{session: s})

	s.FocusField(1)
	epoch := s.Start(1, IMEState{})
	s.Update(1, epoch, validJapaneseState())
	s.Commit(1) // the commit callback re-enters Snapshot while unlocked.
}

type reentrantObserver struct {
	session *IMECompositionSession
}

func (o *reentrantObserver) IMECompositionStarted(int64)           {}
func (o *reentrantObserver) IMECompositionUpdated(int64, IMEState) {}
func (o *reentrantObserver) IMECompositionCommitted(int64, string) { o.session.Snapshot() }
func (o *reentrantObserver) IMECompositionCanceled(int64)          { o.session.Active() }
func (o *reentrantObserver) IMEFocusChanged(int64, bool)           { o.session.FocusedField() }
