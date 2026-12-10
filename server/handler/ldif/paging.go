/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright 2021 The LibreGraph Authors.
 */

package ldif

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/go-ldap/ldap/v3"

	"github.com/libregraph/idm/pkg/ldapserver"
)

const (
	// pagingCursorVersion is the version of the opaque paging cursor payload.
	pagingCursorVersion = 1
	// pagingFingerprintSize is the number of bytes of the search fingerprint
	// that are embedded in a cursor.
	pagingFingerprintSize = 16
	// pagingCookieMACSize is the number of truncated HMAC bytes that
	// authenticate a cursor.
	pagingCookieMACSize = 16
	// defaultPagingTTL is how long a paging cursor remains valid after the
	// search was started, unless configured differently.
	defaultPagingTTL = 15 * time.Minute

	// pagingPayloadSize is the size of the serialized cursor payload.
	// version (1) + fingerprint (16) + generation (8) + offset (4) + expiry (8)
	pagingPayloadSize = 1 + pagingFingerprintSize + 8 + 4 + 8
)

// pagingCursor is the payload of an opaque paged search cookie. Cursors are
// stateless: they carry everything required to resume the search and are
// authenticated with an HMAC. No per-cursor server side state is kept, which
// makes concurrent use, retries and abandonment safe.
type pagingCursor struct {
	// fingerprint binds the cursor to the exact search request it was
	// created for.
	fingerprint [pagingFingerprintSize]byte
	// generation identifies the LDIF data snapshot the search started with.
	// It changes when the data is reloaded, invalidating old cursors.
	generation uint64
	// offset is the index of the first entry of the next page.
	offset uint32
	// expiresAt is the unix timestamp (seconds) after which the cursor is
	// no longer valid.
	expiresAt int64
}

// pagingCookieError describes why a paging cursor was rejected.
type pagingCookieError struct {
	reason string
}

func (e *pagingCookieError) Error() string {
	return "invalid paging cookie: " + e.reason
}

func pagingCookieErr(reason string, args ...interface{}) error {
	return &pagingCookieError{reason: fmt.Sprintf(reason, args...)}
}

// newPagingKey creates a random key used to authenticate paging cursors. A
// key is created for every handler instance, so cursors do not survive a
// service restart.
func newPagingKey() ([]byte, error) {
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		return nil, fmt.Errorf("failed to generate paging key: %w", err)
	}
	return key, nil
}

// newGeneration returns a random identifier for a loaded LDIF data snapshot.
func newGeneration() uint64 {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		// Randomness is only used to distinguish snapshots; time is a
		// sufficient fallback in the unlikely case of a failure.
		return uint64(time.Now().UnixNano())
	}
	return binary.BigEndian.Uint64(b[:])
}

// pagingFingerprint derives a stable digest from the aspects of a search
// request that determine its result set. Using the digest in a cursor
// prevents a cursor from being reused with a different search. The requested
// page size is deliberately not part of the fingerprint: offsets are absolute,
// so a client may continue a search with a different page size.
func pagingFingerprint(req *ldap.SearchRequest) [pagingFingerprintSize]byte {
	attributes := make([]string, len(req.Attributes))
	for i, attribute := range req.Attributes {
		attributes[i] = strings.ToLower(attribute)
	}
	sort.Strings(attributes)

	h := sha256.New()
	fmt.Fprintf(h, "%c", pagingCursorVersion)
	fmt.Fprintf(h, "%s\x00", strings.ToLower(req.BaseDN))
	fmt.Fprintf(h, "%d\x00", req.Scope)
	fmt.Fprintf(h, "%d\x00", req.DerefAliases)
	fmt.Fprintf(h, "%d\x00", req.SizeLimit)
	fmt.Fprintf(h, "%s\x00", req.Filter)
	fmt.Fprintf(h, "%s\x00", strings.Join(attributes, "\x05"))

	var fingerprint [pagingFingerprintSize]byte
	copy(fingerprint[:], h.Sum(nil))
	return fingerprint
}

// encodePagingCursor serializes and authenticates a cursor. The returned
// bytes are what is sent to the client as the paging control cookie.
func (h *ldifHandler) encodePagingCursor(cursor *pagingCursor) []byte {
	payload := make([]byte, 0, pagingPayloadSize)
	payload = append(payload, pagingCursorVersion)
	payload = append(payload, cursor.fingerprint[:]...)
	payload = binary.BigEndian.AppendUint64(payload, cursor.generation)
	payload = binary.BigEndian.AppendUint32(payload, cursor.offset)
	payload = binary.BigEndian.AppendUint64(payload, uint64(cursor.expiresAt))

	mac := hmac.New(sha256.New, h.pagingKey)
	mac.Write(payload)
	signature := mac.Sum(nil)

	cookie := make([]byte, 0, len(payload)+pagingCookieMACSize)
	cookie = append(cookie, payload...)
	cookie = append(cookie, signature[:pagingCookieMACSize]...)

	encoded := base64.RawURLEncoding.EncodeToString(cookie)
	return []byte(encoded)
}

// decodePagingCursor verifies and parses a cursor. The signature is checked
// before any payload field is used.
func (h *ldifHandler) decodePagingCursor(cookie []byte) (*pagingCursor, error) {
	decoded, err := base64.RawURLEncoding.DecodeString(string(cookie))
	if err != nil {
		return nil, pagingCookieErr("cookie is malformed")
	}
	if len(decoded) != pagingPayloadSize+pagingCookieMACSize {
		return nil, pagingCookieErr("cookie has unexpected size")
	}

	payload := decoded[:pagingPayloadSize]
	signature := decoded[pagingPayloadSize:]

	mac := hmac.New(sha256.New, h.pagingKey)
	mac.Write(payload)
	if !hmac.Equal(signature, mac.Sum(nil)[:pagingCookieMACSize]) {
		return nil, pagingCookieErr("cookie signature is invalid")
	}

	if payload[0] != pagingCursorVersion {
		return nil, pagingCookieErr("unsupported cookie version %d", payload[0])
	}

	cursor := &pagingCursor{}
	pos := 1
	copy(cursor.fingerprint[:], payload[pos:pos+pagingFingerprintSize])
	pos += pagingFingerprintSize
	cursor.generation = binary.BigEndian.Uint64(payload[pos:])
	pos += 8
	cursor.offset = binary.BigEndian.Uint32(payload[pos:])
	pos += 4
	cursor.expiresAt = int64(binary.BigEndian.Uint64(payload[pos:]))

	return cursor, nil
}

// pagingTTL returns the configured paging cursor lifetime.
func (h *ldifHandler) pagingTTL() time.Duration {
	if h.options != nil && h.options.PagingTTL > 0 {
		return h.options.PagingTTL
	}
	return defaultPagingTTL
}

// searchPaged handles a search request with a paging control. The full result
// set is materialized in a deterministic (DN sorted) order and the requested
// page is cut out based on the cursor offset. Because every request is
// evaluated independently, replaying the same cursor returns the same page,
// concurrent requests do not interfere and abandoning a cursor does not
// require any cleanup.
func (h *ldifHandler) searchPaged(
	searchReq *ldap.SearchRequest,
	pagingControl *ldap.ControlPaging,
	indexFilter [][]string,
) (ldapserver.ServerSearchResult, error) {
	logger := h.logger.WithField("paging_cookie_len", len(pagingControl.Cookie))

	if pagingControl.PagingSize == 0 {
		// A paging control with size 0 means the client abandons the
		// paged search. There is no server side state to release, so
		// simply acknowledge the abandonment with an empty result.
		logger.Debugln("ldap search paging abandoned")
		return ldapserver.ServerSearchResult{
			Entries:    []*ldap.Entry{},
			Referrals:  []string{},
			Controls:   []ldap.Control{&ldap.ControlPaging{PagingSize: 0, Cookie: []byte{}}},
			ResultCode: ldap.LDAPResultSuccess,
		}, nil
	}

	current := h.load()
	fingerprint := pagingFingerprint(searchReq)

	offset := uint32(0)
	expiresAt := time.Now().Add(h.pagingTTL()).Unix()
	if len(pagingControl.Cookie) > 0 {
		cursor, err := h.decodePagingCursor(pagingControl.Cookie)
		if err != nil {
			logger.WithError(err).Debugln("ldap search paging cursor rejected")
			return ldapserver.ServerSearchResult{
				ResultCode: ldap.LDAPResultUnwillingToPerform,
			}, err
		}
		if cursor.fingerprint != fingerprint {
			err := pagingCookieErr("cookie does not belong to this search request")
			logger.WithError(err).Debugln("ldap search paging cursor rejected")
			return ldapserver.ServerSearchResult{
				ResultCode: ldap.LDAPResultUnwillingToPerform,
			}, err
		}
		if cursor.generation != current.generation {
			err := pagingCookieErr("search results changed or are no longer available; restart the search")
			logger.WithError(err).Debugln("ldap search paging cursor rejected")
			return ldapserver.ServerSearchResult{
				ResultCode: ldap.LDAPResultUnwillingToPerform,
			}, err
		}
		if time.Now().Unix() >= cursor.expiresAt {
			err := pagingCookieErr("cookie expired")
			logger.WithError(err).Debugln("ldap search paging cursor rejected")
			return ldapserver.ServerSearchResult{
				ResultCode: ldap.LDAPResultUnwillingToPerform,
			}, err
		}
		offset = cursor.offset
		// Keep the cursor's absolute expiry, so a cursor cannot be kept
		// alive indefinitely by paging.
		expiresAt = cursor.expiresAt
	}

	entries, resultCode, err := h.buildPagedEntries(current, searchReq, indexFilter)
	if err != nil {
		return ldapserver.ServerSearchResult{
			ResultCode: resultCode,
		}, err
	}

	if int(offset) > len(entries) {
		err := pagingCookieErr("cookie offset is beyond the available results")
		logger.WithError(err).Debugln("ldap search paging cursor rejected")
		return ldapserver.ServerSearchResult{
			ResultCode: ldap.LDAPResultUnwillingToPerform,
		}, err
	}

	pageSize := pagingControl.PagingSize
	if searchReq.SizeLimit > 0 && pageSize > uint32(searchReq.SizeLimit) {
		// A page never exceeds the size limit passed with the request.
		// In practice this case is already handled by treating such
		// requests as non-paged searches.
		pageSize = uint32(searchReq.SizeLimit)
	}

	end := int(offset) + int(pageSize)
	if end > len(entries) {
		end = len(entries)
	}

	var nextCookie []byte
	if end < len(entries) {
		nextCookie = h.encodePagingCursor(&pagingCursor{
			fingerprint: fingerprint,
			generation:  current.generation,
			offset:      uint32(end),
			expiresAt:   expiresAt,
		})
		logger.Debugln("ldap search paging cursor issued")
	} else {
		logger.Debugln("ldap search paging cursor exhausted")
	}

	logger.Debugf("ldap search paging returned %d entries (offset %d of %d)", end-int(offset), offset, len(entries))

	return ldapserver.ServerSearchResult{
		Entries:   entries[offset:end],
		Referrals: []string{},
		Controls: []ldap.Control{&ldap.ControlPaging{
			PagingSize: 0,
			Cookie:     nextCookie,
		}},
		ResultCode: ldap.LDAPResultSuccess,
	}, nil
}

// buildPagedEntries enumerates, filters and materializes the full result set
// of a search in a deterministic order.
func (h *ldifHandler) buildPagedEntries(
	current *ldifMemoryValue,
	searchReq *ldap.SearchRequest,
	indexFilter [][]string,
) ([]*ldap.Entry, ldapserver.LDAPResultCode, error) {
	candidates, err := h.collectSearchCandidates(current, searchReq, indexFilter)
	if err != nil {
		return nil, ldap.LDAPResultOperationsError, err
	}

	// A stable order is required so that consecutive pages neither
	// duplicate nor omit entries. DNs are unique, so sorting by DN makes
	// the ordering total and deterministic.
	sort.Slice(candidates, func(i, j int) bool {
		return candidates[i].DN < candidates[j].DN
	})

	filterPacket, err := ldapserver.CompileFilter(searchReq.Filter)
	if err != nil {
		return nil, ldap.LDAPResultOperationsError, err
	}

	entries := make([]*ldap.Entry, 0, len(candidates))
	for _, entryRecord := range candidates {
		entry := entryRecord.Entry

		// Apply filter.
		keep, resultCode := ldapserver.ServerApplyFilter(filterPacket, entry)
		if resultCode != ldap.LDAPResultSuccess {
			return nil, resultCode, fmt.Errorf("search filter apply error")
		}
		if !keep {
			continue
		}

		// Filter scope.
		keep, resultCode = ldapserver.ServerFilterScope(searchReq.BaseDN, searchReq.Scope, entry)
		if resultCode != ldap.LDAPResultSuccess {
			return nil, resultCode, fmt.Errorf("search scope apply error")
		}
		if !keep {
			continue
		}

		// Make a copy, before filtering attributes, because the entries
		// are shared with concurrently running searches.
		e := &ldap.Entry{
			DN:         entry.DN,
			Attributes: make([]*ldap.EntryAttribute, len(entry.Attributes)),
		}
		copy(e.Attributes, entry.Attributes)

		// Filter attributes from entry.
		resultCode, err = ldapserver.ServerFilterAttributes(searchReq.Attributes, e)
		if err != nil {
			return nil, resultCode, err
		}

		entries = append(entries, e)
	}

	return entries, ldap.LDAPResultSuccess, nil
}

// collectSearchCandidates returns the candidate entries for a search, either
// through the index or, if no usable index match exists, by walking the
// entire subtree. The result is a superset of the final result set; filters
// and scope are applied by the caller.
func (h *ldifHandler) collectSearchCandidates(
	current *ldifMemoryValue,
	searchReq *ldap.SearchRequest,
	indexFilter [][]string,
) ([]*ldifEntry, error) {
	searchBaseDN := strings.ToLower(searchReq.BaseDN)

	var candidates []*ldifEntry
	walk := true
	if len(indexFilter) > 0 {
		// Get entries with help of index.
		walk = false
		var results []*[]*ldifEntry
		for _, f := range indexFilter {
			indexed, found := current.index.Load(f[0], f[1], f[2:]...)
			if !found {
				walk = true
				break
			}
			results = append(results, &indexed)
		}
		if !walk {
			cache := make(map[*ldifEntry]struct{})
			for _, indexed := range results {
				for _, entryRecord := range *indexed {
					if _, cached := cache[entryRecord]; cached {
						// Prevent duplicates.
						continue
					}
					cache[entryRecord] = struct{}{}
					if strings.HasSuffix(entryRecord.DN, searchBaseDN) {
						candidates = append(candidates, entryRecord)
					}
				}
			}
		}
	}
	if walk {
		// Walk through all entries (this is slow).
		h.logger.WithField("filter", searchReq.Filter).Warnln("ldap search filter does not match any index, using slow walk")
		current.t.WalkSuffix([]byte(searchBaseDN), func(key []byte, entryRecord interface{}) bool {
			candidates = append(candidates, entryRecord.(*ldifEntry))
			return false
		})
	}

	return candidates, nil
}
