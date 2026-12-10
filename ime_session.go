// Copyright 2026 The gogpu Authors
// SPDX-License-Identifier: MIT

package gpucontext

import (
	"sync"
	"unicode/utf8"
)

// IME composition session lifecycle (ADR-045).
//
// An IMECompositionSession owns the lifecycle of one platform IME composition
// across the text fields of a window: start, update, commit, cancel, disable
// on focus loss and re-enable on focus gain. At any moment at most one field —
// the focused one — holds a composition. Every text position stays a UTF-8
// byte offset, matching IMETextRange and the Wayland/GTK/winit convention.
//
// The session is a state machine, not an event queue: each method applies one
// lifecycle event atomically under a single mutex and records the result.
// Events are tagged with a monotonically increasing epoch, so an update that
// reaches the session after a cancel, a focus loss or a focus switch is
// recognized as stale and discarded rather than reviving canceled preedit or
// leaking it onto another field.
//
// All methods are safe to call concurrently from any goroutine. The methods
// never invoke user callbacks while holding the lock: observers are notified
// after the state has settled, so an observer that re-enters the session
// cannot deadlock.

// imeEmptyState is the state left behind by commit, cancel and disable: no
// composition, no preedit. It is always valid, so a dropped invalid payload
// simply keeps the previous state and an empty state keeps this one.
var imeEmptyState = IMEState{}

// IMECompositionSession drives the IME composition lifecycle for the text
// fields of one window. The zero value is not usable; create one with
// NewIMECompositionSession.
//
// A session keeps no goroutines and performs no platform calls: it is the
// deterministic core a host window drives from its IME callbacks and focus
// events, and that widgets query for the composition they must render.
type IMECompositionSession struct {
	mu sync.RWMutex

	// epoch increments on every lifecycle event that changes who owns the
	// composition or whether one exists (start, commit, cancel, disable and
	// every focus change). A composition Update carries the epoch observed
	// when its Start was accepted; an update whose epoch differs is stale.
	epoch uint64

	// focusID is the field that currently owns keyboard focus, or -1 when no
	// field is focused. Only the focused field may hold a composition.
	focusID int64

	// ownerID is the field whose composition is active, or -1 when no
	// composition exists. It is always either -1 or equal to focusID.
	ownerID int64

	// active reports whether a composition is in progress.
	active bool

	// state is the last valid composition state. It is imeEmptyState whenever
	// active is false.
	state IMEState

	// observers are notified, outside the lock, after each accepted lifecycle
	// event. Registration is read-mostly and rare, so a copy-on-write slice
	// keeps Notify lock-free for the common path of no registrations.
	observersMu sync.RWMutex
	observers   []IMECompositionObserver

	// fields holds the per-field text buffers used for delete-surrounding
	// requests. Fields are registered once and never removed in normal use;
	// the map is read on every event.
	fields map[int64]*IMEFieldBuffer
}

// IMECompositionObserver follows the composition session. Callbacks run on the
// goroutine that applied the lifecycle event, after the session state has
// settled and without the session lock held, so implementations may call back
// into the session. They must not block.
type IMECompositionObserver interface {
	// IMECompositionStarted is delivered after an accepted Start.
	IMECompositionStarted(fieldID int64)

	// IMECompositionUpdated is delivered after an accepted Update carrying the
	// new state. Invalid and stale updates are not delivered.
	IMECompositionUpdated(fieldID int64, state IMEState)

	// IMECompositionCommitted is delivered after a Commit. The preedit has
	// already been cleared; committed is the text the field must insert.
	IMECompositionCommitted(fieldID int64, committed string)

	// IMECompositionCanceled is delivered after a Cancel or after a focus loss
	// while a composition was active. No preedit text is delivered and none
	// must be inserted: cancellation never commits.
	IMECompositionCanceled(fieldID int64)

	// IMEFocusChanged is delivered after FocusField or Blur, including the
	// no-op case of re-focusing the already focused field. fieldID is -1 after
	// a blur. compositionActive reports whether a composition (now always
	// canceled on blur) was active at the time of the change.
	IMEFocusChanged(fieldID int64, compositionActive bool)
}

// NewIMECompositionSession creates an empty session with no focused field.
func NewIMECompositionSession() *IMECompositionSession {
	return &IMECompositionSession{
		focusID: -1,
		ownerID: -1,
		fields:  make(map[int64]*IMEFieldBuffer),
	}
}

// RegisterField adds the editable text buffer of a field to the session so
// delete-surrounding requests have a target. Registering an existing fieldID
// replaces its buffer. It is safe to call before the field is ever focused.
func (s *IMECompositionSession) RegisterField(fieldID int64, buffer *IMEFieldBuffer) {
	if buffer == nil {
		return
	}
	s.mu.Lock()
	s.fields[fieldID] = buffer
	s.mu.Unlock()
}

// FocusField moves keyboard focus to fieldID and makes it the only field
// allowed to hold a composition. Focusing another field while a composition is
// active cancels that composition without committing it: the old field's
// preedit is dropped before the new field takes over, so preedit can never
// bleed across fields. Re-focusing the already focused field is a no-op apart
// from the focus notification.
func (s *IMECompositionSession) FocusField(fieldID int64) {
	canceledOwner, canceled := s.applyFocus(fieldID)
	if canceled {
		s.notifyCanceled(canceledOwner)
	}
	s.notifyFocus(fieldID, canceled)
}

// applyFocus performs a focus change under the lock and reports whether a
// composition was canceled (and on which field). A focus notification always
// follows, including when the same field is re-focused, matching the semantics
// of a fresh focus event from the window system.
func (s *IMECompositionSession) applyFocus(fieldID int64) (canceledOwner int64, canceled bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.focusID == fieldID {
		return -1, false
	}

	if s.active {
		canceledOwner = s.ownerID
		s.clearCompositionLocked()
		canceled = true
	}

	s.focusID = fieldID
	s.epoch++
	return canceledOwner, canceled
}

// Blur removes keyboard focus. A composition active on the focused field is
// canceled without being committed and the IME is effectively disabled until a
// field is focused again: Start and Update events accepted while no field is
// focused would have no owner, so they are refused. A blur with no active
// focus still delivers the focus notification so observers can mirror the
// platform's disabled event idempotently.
func (s *IMECompositionSession) Blur() {
	s.mu.Lock()
	canceled := s.active
	oldOwner := s.ownerID
	if canceled {
		s.clearCompositionLocked()
	}
	s.focusID = -1
	s.epoch++
	s.mu.Unlock()

	if canceled {
		s.notifyCanceled(oldOwner)
	}
	s.notifyFocus(-1, canceled)
}

// Start begins a composition for fieldID. It is accepted only when fieldID is
// the focused field: a start for an unfocused field (including a field that
// lost focus while the platform's start event was in flight) is refused. Any
// composition already active on the field is replaced by a fresh one.
//
// The returned epoch stamps the composition; pass it to Update so that updates
// from a previous composition are recognized as stale. A refused start returns
// 0, which is never a valid epoch.
func (s *IMECompositionSession) Start(fieldID int64, initial IMEState) (epoch uint64) {
	s.mu.Lock()
	if fieldID != s.focusID {
		s.mu.Unlock()
		return 0
	}

	// A start always begins a new generation, even when replacing an active
	// composition on the same field, so the previous composition's late
	// updates cannot touch the new one.
	s.epoch++
	epoch = s.epoch
	s.ownerID = fieldID
	s.active = true

	// A composing start with valid UTF-8 ranges is taken as-is, including a
	// hidden {-1,-1} cursor. Anything else — invalid UTF-8, a mid-rune cursor
	// or selection — is dropped in favor of an empty composing state rather
	// than clamped or guessed at; the first accepted Update replaces it.
	if initial.Composing && initial.IsValid() {
		s.state = initial
	} else {
		s.state = IMEState{Composing: true}
	}
	state := s.state
	hasInitial := initial.Composing && initial.IsValid()
	s.mu.Unlock()

	s.notifyStarted(fieldID)
	if hasInitial {
		s.notifyUpdated(fieldID, state)
	}
	return epoch
}

// Update applies a composition update stamped with the epoch returned by the
// Start that began this composition. The update is discarded, leaving the
// previous valid state untouched, when:
//
//   - epoch is 0 or does not match the current generation (the update is
//     stale: the composition was committed, canceled, disabled or replaced);
//   - fieldID is not the field that owns the composition (a late event from a
//     field that lost focus);
//   - state fails IMEState.IsValid, which includes mid-rune or out-of-range
//     Cursor and Selection offsets and invalid UTF-8 in CompositionText.
//
// Invalid ranges are never clamped or truncated.
func (s *IMECompositionSession) Update(fieldID int64, epoch uint64, state IMEState) bool {
	s.mu.Lock()
	if !s.active || epoch == 0 || epoch != s.epoch || fieldID != s.ownerID {
		s.mu.Unlock()
		return false
	}
	if !state.Composing || !state.IsValid() {
		s.mu.Unlock()
		return false
	}
	s.state = state
	s.mu.Unlock()

	s.notifyUpdated(fieldID, state)
	return true
}

// Commit ends the composition on fieldID by inserting its final text. The
// composition state is cleared before observers run, so the session never
// exposes a composition after a commit. A commit for a field that does not own
// the active composition — a late commit after a focus switch, for example —
// is refused and inserts nothing. The returned text is empty when refused.
func (s *IMECompositionSession) Commit(fieldID int64) string {
	s.mu.Lock()
	if !s.active || fieldID != s.ownerID {
		s.mu.Unlock()
		return ""
	}
	committed := s.state.CompositionText
	s.clearCompositionLocked()
	s.epoch++
	s.mu.Unlock()

	s.notifyCommitted(fieldID, committed)
	return committed
}

// Cancel abandons the composition on fieldID without inserting any of its
// preedit text. The composition state is cleared. Canceling a composition that
// is not active, or one owned by another field, is a no-op and reports false.
func (s *IMECompositionSession) Cancel(fieldID int64) bool {
	s.mu.Lock()
	if !s.active || fieldID != s.ownerID {
		s.mu.Unlock()
		return false
	}
	s.clearCompositionLocked()
	s.epoch++
	s.mu.Unlock()

	s.notifyCanceled(fieldID)
	return true
}

// clearCompositionLocked drops the active composition. Callers must hold mu
// and are responsible for bumping epoch and notifying observers.
func (s *IMECompositionSession) clearCompositionLocked() {
	s.active = false
	s.ownerID = -1
	s.state = imeEmptyState
}

// Active reports whether a composition is currently in progress.
func (s *IMECompositionSession) Active() bool {
	s.mu.RLock()
	active := s.active
	s.mu.RUnlock()
	return active
}

// CompositionOwner returns the fieldID owning the active composition and true,
// or -1 and false when no composition exists.
func (s *IMECompositionSession) CompositionOwner() (int64, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.ownerID, s.active
}

// FocusedField returns the focused fieldID and true, or -1 and false after a
// blur or before any focus.
func (s *IMECompositionSession) FocusedField() (int64, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.focusID, s.focusID != -1
}

// Snapshot returns the current composition state and the field that owns it.
// The returned IMEState is the zero value when no composition is active; in
// that case ownerID is -1.
func (s *IMECompositionSession) Snapshot() (fieldID int64, state IMEState, active bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.ownerID, s.state, s.active
}

// debugSnapshot reads every lifecycle field under one lock so in-package tests
// can assert cross-field invariants atomically. Public callers get the same
// guarantees through the individual accessors and Snapshot; this helper exists
// because comparing two separately locked reads cannot prove that an
// intermediate state was never visible.
func (s *IMECompositionSession) debugSnapshot() (focusID, ownerID int64, active bool, state IMEState) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.focusID, s.ownerID, s.active, s.state
}

// AddObserver registers an observer for lifecycle notifications. It is safe to
// call at any time; observers added later only see later events.
func (s *IMECompositionSession) AddObserver(o IMECompositionObserver) {
	if o == nil {
		return
	}
	s.observersMu.Lock()
	next := make([]IMECompositionObserver, len(s.observers)+1)
	copy(next, s.observers)
	next[len(s.observers)] = o
	s.observers = next
	s.observersMu.Unlock()
}

// RemoveObserver unregisters a previously added observer. It reports whether
// the observer was found.
func (s *IMECompositionSession) RemoveObserver(o IMECompositionObserver) bool {
	s.observersMu.Lock()
	defer s.observersMu.Unlock()
	for i, candidate := range s.observers {
		if candidate == o {
			next := make([]IMECompositionObserver, 0, len(s.observers)-1)
			next = append(next, s.observers[:i]...)
			next = append(next, s.observers[i+1:]...)
			s.observers = next
			return true
		}
	}
	return false
}

func (s *IMECompositionSession) snapshotObservers() []IMECompositionObserver {
	s.observersMu.RLock()
	observers := s.observers
	s.observersMu.RUnlock()
	return observers
}

func (s *IMECompositionSession) notifyStarted(fieldID int64) {
	for _, o := range s.snapshotObservers() {
		o.IMECompositionStarted(fieldID)
	}
}

func (s *IMECompositionSession) notifyUpdated(fieldID int64, state IMEState) {
	for _, o := range s.snapshotObservers() {
		o.IMECompositionUpdated(fieldID, state)
	}
}

func (s *IMECompositionSession) notifyCommitted(fieldID int64, committed string) {
	for _, o := range s.snapshotObservers() {
		o.IMECompositionCommitted(fieldID, committed)
	}
}

func (s *IMECompositionSession) notifyCanceled(fieldID int64) {
	for _, o := range s.snapshotObservers() {
		o.IMECompositionCanceled(fieldID)
	}
}

func (s *IMECompositionSession) notifyFocus(fieldID int64, compositionActive bool) {
	for _, o := range s.snapshotObservers() {
		o.IMEFocusChanged(fieldID, compositionActive)
	}
}

// ApplyDeleteSurrounding applies an IME delete-surrounding request to the
// focused field's registered buffer. Before and After are UTF-8 byte counts,
// never rune counts (see IMEDeleteSurroundingEvent). It returns false and
// changes nothing when the event is invalid, when no field is focused, when
// the field has no registered buffer, or when honoring the byte counts would
// start or end inside a rune: the request is rejected as a whole instead of
// slicing multi-byte text apart.
//
// On success the deletion is applied atomically, the cursor converges onto the
// single boundary where the two deleted ranges met, and the resulting buffer —
// re-published to the platform IME — is valid UTF-8.
func (s *IMECompositionSession) ApplyDeleteSurrounding(event IMEDeleteSurroundingEvent) bool {
	if !event.IsValid() {
		return false
	}
	s.mu.RLock()
	buffer := s.fields[s.focusID]
	s.mu.RUnlock()
	if buffer == nil {
		return false
	}
	return buffer.DeleteSurrounding(event)
}

// IMEFieldBuffer is the editable UTF-8 text of one text field, together with
// its insertion point and selection anchor. A session holds one buffer per
// registered field and uses it to satisfy delete-surrounding requests. All
// offsets are UTF-8 byte offsets.
//
// A buffer is safe for concurrent use: a widget rendering the field and the
// session applying an IME request may touch it from different goroutines.
type IMEFieldBuffer struct {
	mu sync.RWMutex

	text   string
	cursor int
	anchor int
}

// NewIMEFieldBuffer creates a buffer holding text with a collapsed cursor at
// cursor. The constructor itself rejects invalid UTF-8 or a cursor that does
// not land on a rune boundary by leaving the buffer empty: callers building
// buffers from untrusted input should check the result with Text.
func NewIMEFieldBuffer(text string, cursor int) *IMEFieldBuffer {
	b := &IMEFieldBuffer{}
	initial := IMESurroundingText{Text: text, Cursor: cursor, Anchor: cursor}
	if initial.IsValid() {
		b.text = text
		b.cursor = cursor
		b.anchor = cursor
	}
	return b
}

// Text returns the buffer contents.
func (b *IMEFieldBuffer) Text() string {
	b.mu.RLock()
	text := b.text
	b.mu.RUnlock()
	return text
}

// Cursor returns the insertion point as a UTF-8 byte offset.
func (b *IMEFieldBuffer) Cursor() int {
	b.mu.RLock()
	cursor := b.cursor
	b.mu.RUnlock()
	return cursor
}

// Anchor returns the selection anchor as a UTF-8 byte offset. It equals the
// cursor when the selection is collapsed.
func (b *IMEFieldBuffer) Anchor() int {
	b.mu.RLock()
	anchor := b.anchor
	b.mu.RUnlock()
	return anchor
}

// SetText replaces the whole buffer, for example after a widget edits its
// document independently of the IME. It returns false and keeps the previous
// contents when text is invalid UTF-8 or either endpoint is off a rune
// boundary. A negative anchor means "collapsed selection at cursor".
func (b *IMEFieldBuffer) SetText(text string, cursor, anchor int) bool {
	if anchor < 0 {
		anchor = cursor
	}
	if !utf8.ValidString(text) {
		return false
	}
	surrounding := IMESurroundingText{Text: text, Cursor: cursor, Anchor: anchor}
	if !surrounding.IsValid() {
		return false
	}
	b.mu.Lock()
	b.text = text
	b.cursor = cursor
	b.anchor = anchor
	b.mu.Unlock()
	return true
}

// SurroundingText returns the current buffer as the payload published to the
// platform IME through IMEController.SetIMESurroundingText. It is always valid
// by construction.
func (b *IMEFieldBuffer) SurroundingText() IMESurroundingText {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return IMESurroundingText{Text: b.text, Cursor: b.cursor, Anchor: b.anchor}
}

// DeleteSurrounding deletes Before bytes immediately before the cursor and
// After bytes immediately after it. The session attributes the change to the
// focused field before calling this method; a buffer only models one field.
//
// The request is rejected atomically (false, buffer untouched) when the
// lengths are negative, exceed the available bytes on either side, or would
// cut a multi-byte rune. Byte counts are honored as bytes: they are never
// reinterpreted as rune counts. After a successful deletion the cursor and
// anchor both converge to the boundary where the deleted ranges met, which is
// the only position that stays meaningful once the surrounding text is gone.
func (b *IMEFieldBuffer) DeleteSurrounding(event IMEDeleteSurroundingEvent) bool {
	if !event.IsValid() {
		return false
	}
	b.mu.Lock()
	defer b.mu.Unlock()

	start := b.cursor - event.Before
	end := b.cursor + event.After
	if start < 0 || end > len(b.text) {
		return false
	}
	// A byte offset is a rune boundary when it points at the start of a rune
	// (RuneStart) or at end-of-text. All three offsets — start, the cursor and
	// end — must be boundaries. The deleted bytes in between need not start at
	// a RuneStart: when Before spans whole runes, start lands on the rune
	// start directly before them and the bytes it points at are the first
	// deleted rune's continuation bytes.
	if !isRuneBoundary(b.text, start) {
		return false
	}
	if !isRuneBoundary(b.text, b.cursor) {
		return false
	}
	if !isRuneBoundary(b.text, end) {
		return false
	}

	newText := b.text[:start] + b.text[end:]
	if !utf8.ValidString(newText) {
		return false
	}
	b.text = newText
	b.cursor = start
	b.anchor = start
	return true
}

// isRuneBoundary reports whether offset is a UTF-8 rune boundary in text:
// either end-of-text, or a position pointing at a rune's leading byte.
func isRuneBoundary(text string, offset int) bool {
	return offset == len(text) || utf8.RuneStart(text[offset])
}
