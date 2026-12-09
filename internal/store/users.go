package store

import (
	"context"
	"database/sql"
	"errors"
)

const (
	RoleAdmin = "admin"
	RoleUser  = "user"
)

type User struct {
	ID                 int64  `json:"id"`
	Username           string `json:"username"`
	Role               string `json:"role"`
	Disabled           bool   `json:"disabled"`
	CanViewRequestText bool   `json:"can_view_request_text"`
	Hash               string `json:"-"`
	Revision           int64  `json:"-"`
}

const userColumns = "id, username, role, disabled, can_view_request_text, password_hash, revision"

func scanUser(row interface{ Scan(...any) error }) (User, error) {
	var u User
	err := row.Scan(&u.ID, &u.Username, &u.Role, &u.Disabled, &u.CanViewRequestText, &u.Hash, &u.Revision)
	if errors.Is(err, sql.ErrNoRows) {
		err = ErrNotFound
	}
	return u, err
}

func (s *Store) GetUser(ctx context.Context, id int64) (User, error) {
	return scanUser(s.db.QueryRowContext(ctx, `SELECT `+userColumns+` FROM dashboard_users WHERE id=?`, id))
}

func (s *Store) UserByName(ctx context.Context, username string) (User, error) {
	return scanUser(s.db.QueryRowContext(ctx, `SELECT `+userColumns+` FROM dashboard_users WHERE username=?`, username))
}

func (s *Store) ListUsers(ctx context.Context) ([]User, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+userColumns+` FROM dashboard_users ORDER BY username`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	users := []User{}
	for rows.Next() {
		u, err := scanUser(rows)
		if err != nil {
			return nil, err
		}
		users = append(users, u)
	}
	return users, rows.Err()
}

func (s *Store) CreateUser(ctx context.Context, u User) (User, error) {
	err := s.db.QueryRowContext(ctx, `INSERT INTO dashboard_users(username,role,password_hash,can_view_request_text)
		VALUES(?,?,?,?) ON CONFLICT(username) DO NOTHING RETURNING id`,
		u.Username, u.Role, u.Hash, u.CanViewRequestText).Scan(&u.ID)
	if errors.Is(err, sql.ErrNoRows) {
		return u, ErrUsernameTaken
	}
	return u, err
}

var ErrUsernameTaken = errors.New("логин уже используется")

func (s *Store) UpdateUser(ctx context.Context, u *User) error {
	err := s.db.QueryRowContext(ctx, `UPDATE dashboard_users SET
		revision=revision+CASE WHEN role<>? OR disabled<>? OR password_hash<>? THEN 1 ELSE 0 END,
		role=?, disabled=?, password_hash=?, can_view_request_text=?
		WHERE id=? RETURNING revision`,
		u.Role, u.Disabled, u.Hash, u.Role, u.Disabled, u.Hash, u.CanViewRequestText, u.ID).Scan(&u.Revision)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrNotFound
	}
	return err
}

func (s *Store) TokenKeyID(ctx context.Context, id int64) (int64, error) {
	var keyID int64
	err := s.db.QueryRowContext(ctx, `SELECT key_id FROM tokens WHERE id=?`, id).Scan(&keyID)
	if errors.Is(err, sql.ErrNoRows) {
		err = ErrNotFound
	}
	return keyID, err
}
