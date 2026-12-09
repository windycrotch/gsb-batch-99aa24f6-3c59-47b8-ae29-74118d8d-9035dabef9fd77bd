package store

import (
	"context"
	"database/sql"
	"time"
)

// ActivityBucket — число запросов за двухчасовой интервал.
type ActivityBucket struct {
	From     time.Time `json:"from"`
	Until    time.Time `json:"until"`
	Requests int       `json:"requests"`
}

// LogActivity — показатели журнала за последние 24 часа.
type LogActivity struct {
	Requests int              `json:"requests_today"`
	Errors   int              `json:"errors_today"`
	Tokens   int              `json:"total_tokens_today"`
	P95      *int             `json:"p95_latency_ms"`
	Buckets  []ActivityBucket `json:"activity"`
}

// RecentLogActivity считает показатели по журналу, включая записи удалённых ключей.
func (s *Store) RecentLogActivity(ctx context.Context, now time.Time) (LogActivity, error) {
	const step = 2 * time.Hour
	const intervals = 12
	now = now.Truncate(time.Second).Add(time.Second)
	since := now.Add(-intervals * step)
	out := LogActivity{Buckets: make([]ActivityBucket, intervals)}
	for i := range out.Buckets {
		out.Buckets[i].From = since.Add(time.Duration(i) * step)
		out.Buckets[i].Until = out.Buckets[i].From.Add(step)
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT (ts-?)/?, COUNT(*), SUM(status>=400), SUM(prompt_tokens+completion_tokens)
		FROM request_log WHERE ts>=? AND ts<?
		GROUP BY 1`, since.Unix(), int64(step/time.Second), since.Unix(), now.Unix())
	if err != nil {
		return out, err
	}
	defer rows.Close()
	for rows.Next() {
		var bucket, requests, errors, tokens int
		if err := rows.Scan(&bucket, &requests, &errors, &tokens); err != nil {
			return out, err
		}
		out.Buckets[bucket].Requests = requests
		out.Requests += requests
		out.Errors += errors
		out.Tokens += tokens
	}
	if err := rows.Err(); err != nil {
		return out, err
	}
	var p95 int
	err = s.db.QueryRowContext(ctx, `
		SELECT latency_ms FROM request_log
		WHERE ts>=? AND ts<? AND latency_ms>0
		ORDER BY latency_ms LIMIT 1 OFFSET (
			SELECT MAX(0, (COUNT(*)*95+99)/100-1) FROM request_log
			WHERE ts>=? AND ts<? AND latency_ms>0
		)`, since.Unix(), now.Unix(), since.Unix(), now.Unix()).Scan(&p95)
	switch err {
	case nil:
		out.P95 = &p95
	case sql.ErrNoRows:
	default:
		return out, err
	}
	return out, nil
}
