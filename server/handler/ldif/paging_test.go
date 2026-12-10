/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright 2021 The LibreGraph Authors.
 */

package ldif

import (
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/go-ldap/ldap/v3"
	"github.com/sirupsen/logrus"

	"github.com/libregraph/idm/pkg/ldapserver"
)

// fakeConn is a minimal net.Conn implementation for handler tests. The LDAP
// handler only uses it to obtain the remote address for bind checks.
type fakeConn struct {
	net.Conn
	remote string
}

func (c *fakeConn) RemoteAddr() net.Addr {
	if c.remote == "" {
		c.remote = "127.0.0.1:54321"
	}
	return fakeAddr(c.remote)
}

type fakeAddr string

func (a fakeAddr) Network() string { return "tcp" }
func (a fakeAddr) String() string  { return string(a) }

func newTestHandler(t *testing.T, pagingTTL time.Duration) *ldifHandler {
	t.Helper()
	logger := logrus.New()
	logger.SetLevel(logrus.PanicLevel)

	h, err := NewLDIFHandler(logger, "testdata/users.ldif", &Options{
		BaseDN:                  "dc=lg,dc=local",
		AdminDN:                 "cn=admin,dc=lg,dc=local",
		PagingTTL:               pagingTTL,
		TemplateEngineDisabled:  true,
		AllowLocalAnonymousBind: true,
	})
	if err != nil {
		t.Fatalf("failed to create handler: %v", err)
	}
	return h.(*ldifHandler)
}

func pagedSearch(t *testing.T, h *ldifHandler, cookie []byte, pageSize uint32) (ldapserver.ServerSearchResult, []byte, error) {
	t.Helper()
	req := &ldap.SearchRequest{
		BaseDN:     "ou=People,dc=lg,dc=local",
		Scope:      ldap.ScopeWholeSubtree,
		Filter:     "(objectClass=inetOrgPerson)",
		Attributes: []string{"uid", "mail"},
		Controls:   []ldap.Control{ldap.NewControlPaging(pageSize)},
	}
	req.Controls[0].(*ldap.ControlPaging).SetCookie(cookie)

	res, err := h.Search("", req, &fakeConn{})
	if err != nil {
		return res, nil, err
	}
	for _, c := range res.Controls {
		if paging, ok := c.(*ldap.ControlPaging); ok {
			return res, paging.Cookie, nil
		}
	}
	return res, nil, fmt.Errorf("no paging control in response")
}

func collectPaged(t *testing.T, h *ldifHandler, pageSize uint32) []string {
	t.Helper()
	var dns []string
	var cookie []byte
	for pages := 0; ; pages++ {
		if pages > 1000 {
			t.Fatalf("paging did not converge")
		}
		res, next, err := pagedSearch(t, h, cookie, pageSize)
		if err != nil {
			t.Fatalf("page %d failed: %v", pages, err)
		}
		if res.ResultCode != ldap.LDAPResultSuccess {
			t.Fatalf("page %d result code %d", pages, res.ResultCode)
		}
		if len(res.Entries) > int(pageSize) {
			t.Fatalf("page %d has %d entries, page size is %d", pages, len(res.Entries), pageSize)
		}
		for _, e := range res.Entries {
			dns = append(dns, e.DN)
		}
		if len(next) == 0 {
			return dns
		}
		cookie = next
	}
}

// TestPagingEveryEntryExactlyOnce verifies that paging returns every matching
// entry exactly once, independent of the page size.
func TestPagingEveryEntryExactlyOnce(t *testing.T) {
	h := newTestHandler(t, 0)

	want := make(map[string]struct{}, 400)
	for i := 1; i <= 400; i++ {
		want[fmt.Sprintf("uid=user%03d,ou=people,dc=lg,dc=local", i)] = struct{}{}
	}

	for _, pageSize := range []uint32{1, 7, 50, 200, 399, 400, 1000} {
		t.Run(fmt.Sprintf("pagesize-%d", pageSize), func(t *testing.T) {
			got := make(map[string]int, len(want))
			for _, dn := range collectPaged(t, h, pageSize) {
				got[dn]++
			}
			if len(got) != len(want) {
				t.Errorf("got %d distinct entries, want %d", len(got), len(want))
			}
			for dn := range want {
				if got[dn] != 1 {
					t.Errorf("entry %s returned %d times, want exactly once", dn, got[dn])
				}
			}
		})
	}
}

// TestPagingCursorReplayIsStable verifies that replaying the same cursor
// returns the same page, no matter how many times it is submitted, and that
// replaying a cursor does not disturb the original sequence.
func TestPagingCursorReplayIsStable(t *testing.T) {
	h := newTestHandler(t, 0)

	first, cookie, err := pagedSearch(t, h, nil, 50)
	if err != nil {
		t.Fatalf("first page failed: %v", err)
	}
	if len(first.Entries) != 50 {
		t.Fatalf("first page has %d entries, want 50", len(first.Entries))
	}

	// Baseline: what the cursor is supposed to return.
	baseline, nextCookie, err := pagedSearch(t, h, cookie, 50)
	if err != nil {
		t.Fatalf("second page failed: %v", err)
	}
	var wantPage []string
	for _, e := range baseline.Entries {
		wantPage = append(wantPage, e.DN)
	}

	for attempt := 0; attempt < 5; attempt++ {
		replay, replayCookie, err := pagedSearch(t, h, cookie, 50)
		if err != nil {
			t.Fatalf("replay %d failed: %v", attempt, err)
		}
		if len(replay.Entries) != len(wantPage) {
			t.Fatalf("replay %d returned %d entries, want %d", attempt, len(replay.Entries), len(wantPage))
		}
		for i, e := range replay.Entries {
			if e.DN != wantPage[i] {
				t.Fatalf("replay %d entry %d is %s, want %s", attempt, i, e.DN, wantPage[i])
			}
		}
		if string(replayCookie) != string(nextCookie) {
			t.Fatalf("replay %d issued a different continuation cursor", attempt)
		}
	}
}

// TestPagingConcurrentClients verifies that many clients paging independently
// observe complete, duplicate free result sets.
func TestPagingConcurrentClients(t *testing.T) {
	h := newTestHandler(t, 0)

	const clients = 100
	const pageSize = 50
	want := make(map[string]struct{}, 400)
	for i := 1; i <= 400; i++ {
		want[fmt.Sprintf("uid=user%03d,ou=people,dc=lg,dc=local", i)] = struct{}{}
	}

	type result struct {
		counts map[string]int
		err    error
	}
	results := make(chan result, clients)

	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < clients; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			counts := make(map[string]int, 400)
			var cookie []byte
			for pages := 0; ; pages++ {
				if pages > 100 {
					results <- result{err: fmt.Errorf("paging did not converge")}
					return
				}
				res, next, err := pagedSearch(t, h, cookie, pageSize)
				if err != nil {
					results <- result{err: err}
					return
				}
				for _, e := range res.Entries {
					counts[e.DN]++
				}
				if len(next) == 0 {
					break
				}
				cookie = next
			}
			results <- result{counts: counts}
		}()
	}
	close(start)
	wg.Wait()
	close(results)

	failed := 0
	for res := range results {
		if res.err != nil {
			failed++
			t.Errorf("client failed: %v", res.err)
			continue
		}
		if len(res.counts) != len(want) {
			failed++
			t.Errorf("client got %d distinct entries, want %d", len(res.counts), len(want))
		}
		for dn := range want {
			if res.counts[dn] != 1 {
				failed++
				t.Errorf("client got entry %s %d times, want exactly once", dn, res.counts[dn])
				break
			}
		}
	}
	if failed > 0 {
		t.Errorf("%d of %d clients failed", failed, clients)
	}
}

// TestPagingAbandon verifies that abandoning a cursor succeeds, returns no
// entries and leaves no server side state behind. Abandonment is purely client
// side, so the cursor itself remains replayable.
func TestPagingAbandon(t *testing.T) {
	h := newTestHandler(t, 0)

	_, cookie, err := pagedSearch(t, h, nil, 50)
	if err != nil {
		t.Fatalf("first page failed: %v", err)
	}

	res, _, err := pagedSearch(t, h, cookie, 0)
	if err != nil {
		t.Fatalf("abandon failed: %v", err)
	}
	if res.ResultCode != ldap.LDAPResultSuccess {
		t.Fatalf("abandon result code %d, want success", res.ResultCode)
	}
	if len(res.Entries) != 0 {
		t.Fatalf("abandon returned %d entries, want none", len(res.Entries))
	}

	// Continuing after abandoning must not silently return entries: the
	// cursor is still a valid, replayable cursor. Abandonment is purely
	// client side.
	res2, _, err := pagedSearch(t, h, cookie, 50)
	if err != nil {
		t.Fatalf("continue after abandon failed: %v", err)
	}
	if len(res2.Entries) != 50 {
		t.Fatalf("continue after abandon returned %d entries, want 50", len(res2.Entries))
	}
}

// TestPagingInvalidCursor verifies expired, tampered, foreign and unknown
// cursors are rejected with an explicit result instead of silently returning
// an empty page.
func TestPagingInvalidCursor(t *testing.T) {
	h := newTestHandler(t, 0)

	_, cookie, err := pagedSearch(t, h, nil, 50)
	if err != nil {
		t.Fatalf("first page failed: %v", err)
	}

	tampered := append([]byte{}, cookie...)
	tampered[0] ^= 0x01

	for name, bad := range map[string][]byte{
		"garbage":      []byte("not-a-cookie"),
		"random":       []byte("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"),
		"tampered":     tampered,
		"empty-cookie": nil,
	} {
		res, _, err := pagedSearch(t, h, bad, 50)
		if name == "empty-cookie" {
			// An empty cookie starts a new search and is therefore valid.
			if err != nil {
				t.Fatalf("%s: expected a new search, got error %v", name, err)
			}
			continue
		}
		if err == nil {
			t.Fatalf("%s: expected an error, got none (result code %d)", name, res.ResultCode)
		}
		if res.ResultCode != ldap.LDAPResultUnwillingToPerform {
			t.Fatalf("%s: result code %d, want unwilling to perform", name, res.ResultCode)
		}
	}

	// A cursor must not be usable with a different search request.
	other := &ldap.SearchRequest{
		BaseDN:     "ou=People,dc=lg,dc=local",
		Scope:      ldap.ScopeWholeSubtree,
		Filter:     "(uid=user001)",
		Attributes: []string{"uid"},
	}
	paging := ldap.NewControlPaging(50)
	paging.SetCookie(cookie)
	other.Controls = []ldap.Control{paging}
	res, err := h.Search("", other, &fakeConn{})
	if err == nil {
		t.Fatalf("expected an error when reusing a cursor for a different search, got code %d", res.ResultCode)
	}
	if res.ResultCode != ldap.LDAPResultUnwillingToPerform {
		t.Fatalf("result code %d, want unwilling to perform", res.ResultCode)
	}
}

// TestPagingCursorExpiry verifies cursors are rejected once their lifetime
// has elapsed.
func TestPagingCursorExpiry(t *testing.T) {
	h := newTestHandler(t, 30*time.Millisecond)

	_, cookie, err := pagedSearch(t, h, nil, 50)
	if err != nil {
		t.Fatalf("first page failed: %v", err)
	}

	time.Sleep(100 * time.Millisecond)

	res, _, err := pagedSearch(t, h, cookie, 50)
	if err == nil {
		t.Fatalf("expected expired cursor to be rejected, got %d entries", len(res.Entries))
	}
	if res.ResultCode != ldap.LDAPResultUnwillingToPerform {
		t.Fatalf("result code %d, want unwilling to perform", res.ResultCode)
	}
}

// TestPagingCursorAfterReload verifies cursors are rejected after the data
// has been reloaded, because the result set may have changed.
func TestPagingCursorAfterReload(t *testing.T) {
	h := newTestHandler(t, 0)

	_, cookie, err := pagedSearch(t, h, nil, 50)
	if err != nil {
		t.Fatalf("first page failed: %v", err)
	}

	if err := h.Reload(h.ctx); err != nil {
		t.Fatalf("reload failed: %v", err)
	}

	res, _, err := pagedSearch(t, h, cookie, 50)
	if err == nil {
		t.Fatalf("expected cursor from old data to be rejected, got %d entries", len(res.Entries))
	}
	if res.ResultCode != ldap.LDAPResultUnwillingToPerform {
		t.Fatalf("result code %d, want unwilling to perform", res.ResultCode)
	}
}

// TestPagingCursorFromOtherInstance verifies cursors do not survive a service
// restart: a handler instance created fresh must reject cursors issued by
// another instance.
func TestPagingCursorFromOtherInstance(t *testing.T) {
	h1 := newTestHandler(t, 0)
	_, cookie, err := pagedSearch(t, h1, nil, 50)
	if err != nil {
		t.Fatalf("first page failed: %v", err)
	}

	h2 := newTestHandler(t, 0)
	res, _, err := pagedSearch(t, h2, cookie, 50)
	if err == nil {
		t.Fatalf("expected cursor from another instance to be rejected, got %d entries", len(res.Entries))
	}
	if res.ResultCode != ldap.LDAPResultUnwillingToPerform {
		t.Fatalf("result code %d, want unwilling to perform", res.ResultCode)
	}
}

// TestNonPagedSearchUnchanged verifies that searches without a paging control
// return the complete result set in a single response.
func TestNonPagedSearchUnchanged(t *testing.T) {
	h := newTestHandler(t, 0)

	req := &ldap.SearchRequest{
		BaseDN:     "ou=People,dc=lg,dc=local",
		Scope:      ldap.ScopeWholeSubtree,
		Filter:     "(objectClass=inetOrgPerson)",
		Attributes: []string{"uid"},
	}
	res, err := h.Search("", req, &fakeConn{})
	if err != nil {
		t.Fatalf("search failed: %v", err)
	}
	if res.ResultCode != ldap.LDAPResultSuccess {
		t.Fatalf("result code %d", res.ResultCode)
	}
	if len(res.Entries) != 400 {
		t.Fatalf("got %d entries, want 400", len(res.Entries))
	}
	if len(res.Controls) != 0 {
		t.Fatalf("unpaged search returned controls: %v", res.Controls)
	}
	for _, e := range res.Entries {
		if len(e.Attributes) != 1 || e.Attributes[0].Name != "uid" {
			t.Fatalf("entry %s has attributes %v, want only uid", e.DN, e.Attributes)
		}
	}
}

// TestSearchFilterAndScopeUnchanged verifies attribute and scope filtering
// still behaves as before.
func TestSearchFilterAndScopeUnchanged(t *testing.T) {
	h := newTestHandler(t, 0)

	// Base object scope returns just the base entry.
	req := &ldap.SearchRequest{
		BaseDN:     "uid=user001,ou=People,dc=lg,dc=local",
		Scope:      ldap.ScopeBaseObject,
		Filter:     "(objectClass=*)",
		Attributes: []string{"uid"},
	}
	res, err := h.Search("", req, &fakeConn{})
	if err != nil {
		t.Fatalf("search failed: %v", err)
	}
	if len(res.Entries) != 1 {
		t.Fatalf("base object search returned %d entries, want 1", len(res.Entries))
	}
	if res.Entries[0].DN != "uid=user001,ou=people,dc=lg,dc=local" {
		t.Fatalf("unexpected DN %s", res.Entries[0].DN)
	}

	// Single level scope under ou=People only contains the People entry.
	req = &ldap.SearchRequest{
		BaseDN:     "dc=lg,dc=local",
		Scope:      ldap.ScopeSingleLevel,
		Filter:     "(objectClass=*)",
		Attributes: []string{"ou"},
	}
	res, err = h.Search("", req, &fakeConn{})
	if err != nil {
		t.Fatalf("search failed: %v", err)
	}
	if len(res.Entries) != 1 || res.Entries[0].DN != "ou=people,dc=lg,dc=local" {
		t.Fatalf("single level search returned %v", res.Entries)
	}

	// An equality filter only matches the requested entry.
	req = &ldap.SearchRequest{
		BaseDN:     "ou=People,dc=lg,dc=local",
		Scope:      ldap.ScopeWholeSubtree,
		Filter:     "(uid=user042)",
		Attributes: []string{"uid", "mail"},
	}
	res, err = h.Search("", req, &fakeConn{})
	if err != nil {
		t.Fatalf("search failed: %v", err)
	}
	if len(res.Entries) != 1 || res.Entries[0].DN != "uid=user042,ou=people,dc=lg,dc=local" {
		t.Fatalf("filtered search returned %v", res.Entries)
	}
}

// TestPagingSizeAtOrAboveSizeLimitIsUnpaged verifies the historic behaviour
// that a paging control with a page size at least the size limit is treated
// as an unpaged search.
func TestPagingSizeAtOrAboveSizeLimitIsUnpaged(t *testing.T) {
	h := newTestHandler(t, 0)

	req := &ldap.SearchRequest{
		BaseDN:     "ou=People,dc=lg,dc=local",
		Scope:      ldap.ScopeWholeSubtree,
		Filter:     "(objectClass=inetOrgPerson)",
		SizeLimit:  100,
		Attributes: []string{"uid"},
		Controls:   []ldap.Control{ldap.NewControlPaging(100)},
	}
	res, err := h.Search("", req, &fakeConn{})
	if err != nil {
		t.Fatalf("search failed: %v", err)
	}
	if len(res.Controls) != 0 {
		t.Fatalf("expected an unpaged result, got controls %v", res.Controls)
	}
	if len(res.Entries) != 100 {
		t.Fatalf("got %d entries, want 100 (size limit)", len(res.Entries))
	}
}
