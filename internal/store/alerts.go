package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"
)

// AlertEvent хранит данные уведомления, без учётных данных и адреса получателя.
type AlertEvent struct {
	KeyID   int64   `json:"key_id"`
	KeyName string  `json:"key_name,omitempty"`
	Level   string  `json:"level"`
	Sample  Sample  `json:"sample"`
	Warn    float64 `json:"warn"`
	Crit    float64 `json:"crit"`
}

type AlertAttempt struct {
	ID        int64      `json:"id"`
	TS        time.Time  `json:"ts"`
	Channel   string     `json:"channel"`
	Event     AlertEvent `json:"event"`
	Status    string     `json:"status"`
	Error     string     `json:"error,omitempty"`
	RetryOf   int64      `json:"retry_of,omitempty"`
	Retryable bool       `json:"retryable"`
}

// AlertState записывает новое состояние и сообщает, изменилось ли оно.
func (s *Store) AlertState(ctx context.Context, keyID int64, scope, value string) (bool, error) {
	res, err := s.db.ExecContext(ctx, `INSERT INTO alert_state(key_id,scope,value) VALUES(?,?,?)
		ON CONFLICT(key_id,scope) DO UPDATE SET value=excluded.value WHERE value<>excluded.value`, keyID, scope, value)
	if err != nil {
		return false, err
	}
	count, err := res.RowsAffected()
	return count != 0, err
}

// RecoverAlertKey снимает зафиксированный сбой. Первый успешный опрос не является восстановлением.
func (s *Store) RecoverAlertKey(ctx context.Context, keyID int64) (bool, error) {
	res, err := s.db.ExecContext(ctx, `UPDATE alert_state SET value='ok' WHERE key_id=? AND scope='key' AND value='error'`, keyID)
	if err != nil {
		return false, err
	}
	count, err := res.RowsAffected()
	return count != 0, err
}

const alertPendingTimeout = time.Minute

var ErrAlertAlreadyRetried = errors.New("уведомление уже повторено или ещё отправляется")

func (s *Store) StartAlert(ctx context.Context, channel string, event AlertEvent, retryOf int64) (int64, error) {
	data, err := json.Marshal(event)
	if err != nil {
		return 0, err
	}
	now := time.Now()
	if retryOf == 0 {
		res, err := s.db.ExecContext(ctx, `INSERT INTO alert_history(ts,channel,event_json) VALUES(?,?,?)`, now.Unix(), channel, data)
		if err != nil {
			return 0, err
		}
		return res.LastInsertId()
	}
	var id int64
	err = s.db.QueryRowContext(ctx, `INSERT INTO alert_history(ts,channel,event_json,retry_of)
		SELECT ?, channel, event_json, id FROM alert_history WHERE id=?
		AND (status='failed' OR (status='pending' AND ts<=?))
		ON CONFLICT(retry_of) DO NOTHING RETURNING id`, now.Unix(), retryOf, now.Add(-alertPendingTimeout).Unix()).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, ErrAlertAlreadyRetried
	}
	return id, err
}

func (s *Store) FinishAlert(ctx context.Context, id int64, status, message string) error {
	_, err := s.db.ExecContext(ctx, `UPDATE alert_history SET status=?, error=? WHERE id=?`, status, message, id)
	return err
}

const alertHistoryColumns = `SELECT a.id,a.ts,a.channel,a.event_json,a.status,a.error,
	COALESCE(a.retry_of,0), EXISTS(SELECT 1 FROM alert_history AS r WHERE r.retry_of=a.id) FROM alert_history AS a`

func scanAlert(row interface{ Scan(...any) error }) (AlertAttempt, error) {
	var a AlertAttempt
	var ts int64
	var data string
	var retried bool
	if err := row.Scan(&a.ID, &ts, &a.Channel, &data, &a.Status, &a.Error, &a.RetryOf, &retried); err != nil {
		return a, err
	}
	if err := json.Unmarshal([]byte(data), &a.Event); err != nil {
		return a, err
	}
	a.TS = time.Unix(ts, 0)
	if a.Status == "pending" && time.Since(a.TS) >= alertPendingTimeout {
		a.Status = "unknown"
	}
	a.Retryable = !retried && a.Event.Level != "test" && (a.Status == "failed" || a.Status == "unknown")
	return a, nil
}

func (s *Store) AlertAttempt(ctx context.Context, id int64) (AlertAttempt, error) {
	a, err := scanAlert(s.db.QueryRowContext(ctx, alertHistoryColumns+` WHERE a.id=?`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return a, ErrNotFound
	}
	return a, err
}

func (s *Store) AlertHistory(ctx context.Context, before int64, channel string, limit int) ([]AlertAttempt, error) {
	rows, err := s.db.QueryContext(ctx, alertHistoryColumns+
		` WHERE (?=0 OR a.id<?) AND (?='' OR a.channel=?) ORDER BY a.id DESC LIMIT ?`, before, before, channel, channel, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	attempts := make([]AlertAttempt, 0, limit)
	for rows.Next() {
		a, err := scanAlert(rows)
		if err != nil {
			return nil, err
		}
		attempts = append(attempts, a)
	}
	return attempts, rows.Err()
}
