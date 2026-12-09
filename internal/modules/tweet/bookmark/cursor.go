package tweetbookmark

import (
	"encoding/base64"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Cursor encoding for the keyset pagination over
// (tweet_bookmarks.created_at DESC, tweet_bookmarks.tweet_id DESC).
//
// The logical payload is "<unix-nano>|<tweet-id>". It is encoded with
// unpadded URL-safe base64 so an opaque cursor can be placed directly in a
// query string without percent-encoding (standard base64's '+' would be
// decoded as a space by form parsing and break the next page). Decoding is
// tolerant of the historical standard-base64 form and of '+' corruption.

// cursorEpochFloor rejects cursors carrying impossible/expired timestamps
// (e.g. the zero value encoded as "0|1"). Real bookmark rows are created
// with NOW() and test fixtures use the current time.
var cursorEpochFloor = time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)

// EncodeCursor encodes the keyset position of the last row of a page.
func EncodeCursor(ts time.Time, id int64) string {
	raw := fmt.Sprintf("%d|%d", ts.UnixNano(), id)
	return base64.RawURLEncoding.EncodeToString([]byte(raw))
}

// DecodeCursor decodes a cursor. An empty (or whitespace-only) cursor means
// the first page and returns nil keys. Malformed, structurally impossible
// or expired cursors return an error; the service maps that to a 4xx
// client error rather than an empty page or a 5xx.
func DecodeCursor(cur string) (*time.Time, *int64, error) {
	cur = strings.TrimSpace(cur)
	if cur == "" {
		return nil, nil, nil
	}

	raw, err := decodeCursorBase64(cur)
	if err != nil {
		return nil, nil, err
	}

	parts := strings.Split(string(raw), "|")
	if len(parts) != 2 {
		return nil, nil, fmt.Errorf("invalid cursor: expected timestamp|id")
	}

	nanos, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil || nanos <= 0 {
		return nil, nil, fmt.Errorf("invalid cursor timestamp")
	}
	id, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil || id <= 0 {
		return nil, nil, fmt.Errorf("invalid cursor tweet id")
	}

	ts := time.Unix(0, nanos).UTC()
	// Allow modest clock skew between the API host and the database.
	if ts.Before(cursorEpochFloor) || ts.After(time.Now().Add(24*time.Hour)) {
		return nil, nil, fmt.Errorf("cursor is expired or out of range")
	}
	return &ts, &id, nil
}

// decodeCursorBase64 accepts URL-safe unpadded cursors produced by
// EncodeCursor, padded URL/standard encodings, and the legacy standard
// encoding whose '+' characters may have been turned into spaces by
// application/x-www-form-urlencoded query parsing.
func decodeCursorBase64(cur string) ([]byte, error) {
	candidates := []string{cur}

	// Repair the common query-string corruption: '+' -> space.
	if strings.Contains(cur, " ") {
		candidates = append(candidates, strings.ReplaceAll(cur, " ", "+"))
	}

	decoders := []*base64.Encoding{
		base64.RawURLEncoding,
		base64.URLEncoding,
		base64.RawStdEncoding,
		base64.StdEncoding,
	}

	var lastErr error
	for _, candidate := range candidates {
		for _, enc := range decoders {
			raw, err := enc.DecodeString(candidate)
			if err == nil && len(raw) > 0 {
				return raw, nil
			}
			if err != nil {
				lastErr = err
			}
		}
	}
	if lastErr == nil {
		lastErr = fmt.Errorf("empty cursor payload")
	}
	return nil, fmt.Errorf("invalid cursor encoding: %w", lastErr)
}
