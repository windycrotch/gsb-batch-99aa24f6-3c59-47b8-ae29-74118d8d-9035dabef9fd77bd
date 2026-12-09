package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"

	"naparnikadmin/internal/config"
)

type ServerToolCounts struct {
	Allowed  int64 `json:"allowed"`
	Rejected int64 `json:"rejected"`
}

type ServerToolDay struct {
	Day  string `json:"day"`
	Name string `json:"name"`
	ServerToolCounts
}

// CountServerTool records a decision against the server's local calendar day.
func (t *RequestTrace) CountServerTool(at time.Time, name string, allowed bool) {
	day := at.In(time.Local).Format(time.DateOnly)
	counts := t.ServerToolStats[day]
	if counts == nil {
		counts = make(map[string]ServerToolCounts)
		t.ServerToolStats[day] = counts
	}
	total := counts[name]
	if allowed {
		total.Allowed++
	} else {
		total.Rejected++
	}
	counts[name] = total
}

func updateServerToolDaily(ctx context.Context, tx *sql.Tx, daily map[string]map[string]ServerToolCounts) error {
	for day, counts := range daily {
		data, err := json.Marshal(counts)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO server_tool_daily(day,name,allowed,rejected)
			SELECT ?, key, value ->> 'allowed', value ->> 'rejected' FROM json_each(?) WHERE 1
			ON CONFLICT(day,name) DO UPDATE SET allowed=allowed+excluded.allowed, rejected=rejected+excluded.rejected`,
			day, string(data)); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) ServerToolDaily(ctx context.Context, from, until string) ([]ServerToolDay, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT day,name,allowed,rejected FROM server_tool_daily
		WHERE day BETWEEN ? AND ? ORDER BY day DESC, (allowed+rejected) DESC, name`, from, until)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []ServerToolDay{}
	for rows.Next() {
		var day ServerToolDay
		if err := rows.Scan(&day.Day, &day.Name, &day.Allowed, &day.Rejected); err != nil {
			return nil, err
		}
		out = append(out, day)
	}
	return out, rows.Err()
}

// PurgeServerToolDaily clears the daily counters independently of the request journal.
func (s *Store) PurgeServerToolDaily(ctx context.Context) (int64, error) {
	result, err := s.db.ExecContext(ctx, `DELETE FROM server_tool_daily`)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected()
}

// RecentServerTools returns names observed in up to 2,000 recent requests.
// Pass zero for all keys. Retention follows the request journal.
func (s *Store) RecentServerTools(ctx context.Context, keyID int64) ([]string, error) {
	filter := ` ORDER BY ts DESC, id DESC LIMIT 2000`
	var args []any
	if keyID != 0 {
		filter = ` WHERE key_id=?` + filter
		args = append(args, keyID)
	}
	rows, err := s.db.QueryContext(ctx, `WITH recent AS (
		SELECT trace_json FROM request_log`+filter+`
	) SELECT DISTINCT tool.value ->> 'name' AS name
	FROM recent, json_each(CASE WHEN json_valid(trace_json) THEN trace_json ELSE '{}' END, '$.server_tools') AS tool
	WHERE tool.type='object' AND name IS NOT NULL ORDER BY name LIMIT 256`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	names := []string{}
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		if config.ValidServerToolName(name) {
			names = append(names, name)
		}
	}
	return names, rows.Err()
}
