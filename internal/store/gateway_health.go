package store

import (
	"context"
	"time"
)

// Keep the classification shared by the health summary, journal and CSV.
const logErrorCause = `CASE
	WHEN status < 400 THEN ''
	WHEN error_type = 'bad_stream' THEN 'stream'
	WHEN error_type = 'recovery_pending' THEN 'recovery'
	WHEN error_type IN ('budget_exceeded','rate_limit_exceeded','no_active_tariff') OR status = 429 THEN 'limit'
	WHEN error_type = 'timeout' OR status = 504 THEN 'timeout'
	WHEN error_type IN ('upstream_error','upstream_connection','bad_response','connection','llm','database') OR status IN (502,503) THEN 'upstream'
	ELSE 'other' END`

const (
	logTraceJSON     = `CASE WHEN json_valid(trace_json) THEN trace_json ELSE '{}' END`
	logTraceQueue    = `json_extract(` + logTraceJSON + `,'$.queue_ms')`
	logTraceDialog   = `COALESCE(json_extract(` + logTraceJSON + `,'$.dialog'),'')`
	logTraceRecovery = `(` + logTraceDialog + `='recovered' OR error_type='recovery_pending')`
)

func ValidLogErrorCause(cause string) bool {
	switch cause {
	case "", "stream", "recovery", "limit", "timeout", "upstream", "other":
		return true
	default:
		return false
	}
}

type GatewayHealth struct {
	Hour GatewayHealthWindow `json:"hour"`
	Day  GatewayHealthWindow `json:"day"`
}

type GatewayHealthWindow struct {
	From             time.Time      `json:"from"`
	Until            time.Time      `json:"until"`
	Requests         int            `json:"requests"`
	Errors           map[string]int `json:"errors"`
	QueueMS          int64          `json:"queue_ms"`
	QueueSamples     int            `json:"queue_samples"`
	RecoveryAttempts int            `json:"recovery_attempts"`
	Recovered        int            `json:"recovered"`
}

func (s *Store) RecentGatewayHealth(ctx context.Context, now time.Time) (GatewayHealth, error) {
	until := now.Truncate(time.Second).Add(time.Second)
	out := GatewayHealth{
		Hour: GatewayHealthWindow{From: until.Add(-time.Hour), Until: until, Errors: map[string]int{}},
		Day:  GatewayHealthWindow{From: until.Add(-24 * time.Hour), Until: until, Errors: map[string]int{}},
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT ts>=? AS recent, `+logErrorCause+` AS cause, COUNT(*),
			COALESCE(SUM(`+logTraceQueue+`),0), COUNT(`+logTraceQueue+`),
			SUM(`+logTraceRecovery+`), SUM(`+logTraceDialog+`='recovered' AND status<400)
		FROM request_log WHERE ts>=? AND ts<? GROUP BY recent,cause`,
		out.Hour.From.Unix(), out.Day.From.Unix(), until.Unix())
	if err != nil {
		return out, err
	}
	defer rows.Close()
	for rows.Next() {
		var recent bool
		var cause string
		var requests, samples, attempts, recovered int
		var queueMS int64
		if err := rows.Scan(&recent, &cause, &requests, &queueMS, &samples, &attempts, &recovered); err != nil {
			return out, err
		}
		add := func(window *GatewayHealthWindow) {
			window.Requests += requests
			if cause != "" {
				window.Errors[cause] += requests
			}
			window.QueueMS += queueMS
			window.QueueSamples += samples
			window.RecoveryAttempts += attempts
			window.Recovered += recovered
		}
		add(&out.Day)
		if recent {
			add(&out.Hour)
		}
	}
	return out, rows.Err()
}
