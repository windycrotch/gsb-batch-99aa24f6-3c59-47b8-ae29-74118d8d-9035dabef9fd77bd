/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright 2021 The LibreGraph Authors.
 */

package ldif

import (
	"fmt"
	"net"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/go-ldap/ldap/v3"
	"github.com/go-logr/logr"
	"github.com/sirupsen/logrus"

	"github.com/libregraph/idm/pkg/ldapserver"
)

// startLDAPServer starts an in-process LDAP server backed by the test LDIF
// file and returns its listen address.
func startLDAPServer(t *testing.T) (string, func()) {
	t.Helper()

	logger := logrus.New()
	logger.SetLevel(logrus.PanicLevel)
	ldapserver.Logger(logr.Discard())

	h, err := NewLDIFHandler(logger, "testdata/users.ldif", &Options{
		BaseDN:                  "dc=lg,dc=local",
		AdminDN:                 "cn=admin,dc=lg,dc=local",
		TemplateEngineDisabled:  true,
		AllowLocalAnonymousBind: true,
	})
	if err != nil {
		t.Fatalf("failed to create handler: %v", err)
	}

	s := ldapserver.NewServer()
	s.AddFunc("", h)
	s.BindFunc("", h)
	s.SearchFunc("", h)
	s.CloseFunc("", h)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		if serveErr := s.Serve(ln); serveErr != nil {
			t.Logf("server stopped: %v", serveErr)
		}
	}()

	return ln.Addr().String(), func() {
		close(s.Quit)
		<-done
	}
}

func dial(t *testing.T, addr string) *ldap.Conn {
	t.Helper()
	conn, err := ldap.DialURL("ldap://" + addr)
	if err != nil {
		t.Fatalf("failed to dial: %v", err)
	}
	return conn
}

// TestE2EPagingOverLDAP exercises the full LDAP protocol path with a real
// client, using the client's paging helper (which sends an abandon request at
// the end).
func TestE2EPagingOverLDAP(t *testing.T) {
	addr, stop := startLDAPServer(t)
	defer stop()

	conn := dial(t, addr)
	defer conn.Close()

	req := ldap.NewSearchRequest(
		"ou=People,dc=lg,dc=local",
		ldap.ScopeWholeSubtree, ldap.NeverDerefAliases, 0, 0, false,
		"(objectClass=inetOrgPerson)",
		[]string{"uid", "mail"},
		nil,
	)

	res, err := conn.SearchWithPaging(req, 50)
	if err != nil {
		t.Fatalf("SearchWithPaging failed: %v", err)
	}
	if len(res.Entries) != 400 {
		t.Fatalf("got %d entries, want 400", len(res.Entries))
	}
	seen := make(map[string]struct{}, 400)
	for _, e := range res.Entries {
		if _, ok := seen[e.DN]; ok {
			t.Fatalf("duplicate entry %s", e.DN)
		}
		seen[e.DN] = struct{}{}
	}
}

// TestE2EConcurrentPagingOverLDAP runs 100 concurrent clients which each page
// through the full result set with 5 pages, using one connection per client.
func TestE2EConcurrentPagingOverLDAP(t *testing.T) {
	addr, stop := startLDAPServer(t)
	defer stop()

	const clients = 100
	const pageSize = 100 // 400 entries with page size 100 is 4 pages.

	start := time.Now()

	var wg sync.WaitGroup
	errCh := make(chan error, clients)
	for i := 0; i < clients; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			conn, err := ldap.DialURL("ldap://" + addr)
			if err != nil {
				errCh <- err
				return
			}
			defer conn.Close()
			req := ldap.NewSearchRequest(
				"ou=People,dc=lg,dc=local",
				ldap.ScopeWholeSubtree, ldap.NeverDerefAliases, 0, 0, false,
				"(objectClass=inetOrgPerson)",
				[]string{"uid"},
				nil,
			)
			res, err := conn.SearchWithPaging(req, pageSize)
			if err != nil {
				errCh <- err
				return
			}
			if len(res.Entries) != 400 {
				errCh <- fmt.Errorf("got %d entries, want 400", len(res.Entries))
			}
		}()
	}
	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Errorf("client failed: %v", err)
	}

	elapsed := time.Since(start)
	t.Logf("100 concurrent clients paging 400 entries took %s", elapsed)
	if elapsed > 5*time.Second {
		t.Errorf("concurrent paging took %s, want at most 5s", elapsed)
	}
}

// TestE2EReplayAndAbandonOverLDAP verifies via the wire protocol that a cursor
// can be replayed, that an abandoned paging search can be resumed, and that a
// rejected cursor produces an explicit error without breaking the connection.
func TestE2EReplayAndAbandonOverLDAP(t *testing.T) {
	addr, stop := startLDAPServer(t)
	defer stop()

	conn := dial(t, addr)
	defer conn.Close()

	newReq := func() (*ldap.SearchRequest, *ldap.ControlPaging) {
		req := ldap.NewSearchRequest(
			"ou=People,dc=lg,dc=local",
			ldap.ScopeWholeSubtree, ldap.NeverDerefAliases, 0, 0, false,
			"(objectClass=inetOrgPerson)",
			[]string{"uid"},
			nil,
		)
		paging := ldap.NewControlPaging(50)
		req.Controls = append(req.Controls, paging)
		return req, paging
	}

	req, paging := newReq()
	res, err := conn.Search(req)
	if err != nil {
		t.Fatalf("first page failed: %v", err)
	}
	if len(res.Entries) != 50 {
		t.Fatalf("first page has %d entries, want 50", len(res.Entries))
	}
	nextCookie := ldap.FindControl(res.Controls, ldap.ControlTypePaging).(*ldap.ControlPaging).Cookie

	// Replay the same cursor multiple times: same page each time.
	req, paging = newReq()
	paging.SetCookie(nextCookie)
	baseline, err := conn.Search(req)
	if err != nil {
		t.Fatalf("second page failed: %v", err)
	}
	if len(baseline.Entries) != 50 {
		t.Fatalf("second page has %d entries, want 50", len(baseline.Entries))
	}
	var wantDNs []string
	for _, e := range baseline.Entries {
		wantDNs = append(wantDNs, e.DN)
	}
	for i := 0; i < 3; i++ {
		req, paging = newReq()
		paging.SetCookie(nextCookie)
		replay, err := conn.Search(req)
		if err != nil {
			t.Fatalf("replay %d failed: %v", i, err)
		}
		if len(replay.Entries) != 50 {
			t.Fatalf("replay %d returned %d entries, want 50", i, len(replay.Entries))
		}
		for j, e := range replay.Entries {
			if e.DN != wantDNs[j] {
				t.Fatalf("replay %d entry %d is %s, want %s", i, j, e.DN, wantDNs[j])
			}
		}
	}

	// Abandon, then resume the same cursor. Abandonment needs no server
	// state and must not invalidate the cursor.
	req, paging = newReq()
	paging.SetCookie(nextCookie)
	paging.PagingSize = 0
	abandonRes, err := conn.Search(req)
	if err != nil {
		t.Fatalf("abandon failed: %v", err)
	}
	if len(abandonRes.Entries) != 0 {
		t.Fatalf("abandon returned %d entries, want none", len(abandonRes.Entries))
	}

	req, paging = newReq()
	paging.SetCookie(nextCookie)
	resume, err := conn.Search(req)
	if err != nil {
		t.Fatalf("resume failed: %v", err)
	}
	if len(resume.Entries) != 50 {
		t.Fatalf("resume returned %d entries, want 50", len(resume.Entries))
	}

	// A garbage cursor is rejected with an explicit error and the
	// connection still works afterwards.
	req, paging = newReq()
	paging.SetCookie([]byte("garbage-cookie"))
	if _, err := conn.Search(req); err == nil {
		t.Fatalf("expected invalid cursor to be rejected")
	}

	req, _ = newReq()
	after, err := conn.Search(req)
	if err != nil {
		t.Fatalf("search after rejected cursor failed: %v", err)
	}
	if len(after.Entries) != 50 {
		t.Fatalf("search after rejected cursor returned %d entries, want 50", len(after.Entries))
	}
}

// TestE2EPagingLatency checks the p95 latency of a single paged request over
// 200 results.
func TestE2EPagingLatency(t *testing.T) {
	addr, stop := startLDAPServer(t)
	defer stop()

	conn := dial(t, addr)
	defer conn.Close()

	const runs = 200
	latencies := make([]time.Duration, 0, runs)
	for i := 0; i < runs; i++ {
		req := ldap.NewSearchRequest(
			"ou=People,dc=lg,dc=local",
			ldap.ScopeWholeSubtree, ldap.NeverDerefAliases, 0, 0, false,
			"(objectClass=inetOrgPerson)",
			[]string{"uid", "mail", "cn"},
			nil,
		)
		paging := ldap.NewControlPaging(200)
		req.Controls = append(req.Controls, paging)

		start := time.Now()
		res, err := conn.Search(req)
		latencies = append(latencies, time.Since(start))
		if err != nil {
			t.Fatalf("run %d failed: %v", i, err)
		}
		if len(res.Entries) != 200 {
			t.Fatalf("run %d returned %d entries, want 200", i, len(res.Entries))
		}
	}

	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	p95 := latencies[(runs*95)/100-1]
	t.Logf("p95 latency of a 200 entry page: %s (max %s)", p95, latencies[len(latencies)-1])
	if p95 > 200*time.Millisecond {
		t.Errorf("p95 latency %s exceeds 200ms", p95)
	}
}
