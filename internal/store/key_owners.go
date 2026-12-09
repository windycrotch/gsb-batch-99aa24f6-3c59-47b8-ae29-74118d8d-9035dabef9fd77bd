package store

import (
	"context"
	"database/sql"
)

func (s *Store) migrateKeyOwners() error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var legacyColumn int
	if err := tx.QueryRow(`SELECT count(*) FROM pragma_table_info('naparnik_keys') WHERE name='owner_id'`).Scan(&legacyColumn); err != nil {
		return err
	}
	if legacyColumn != 0 {
		if _, err := tx.Exec(`
			INSERT OR IGNORE INTO naparnik_key_owners(key_id,user_id)
			    SELECT id,owner_id FROM naparnik_keys WHERE owner_id IS NOT NULL;
			DROP INDEX IF EXISTS idx_naparnik_keys_owner;
			ALTER TABLE naparnik_keys DROP COLUMN owner_id;`); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func insertKeyOwners(ctx context.Context, tx *sql.Tx, keyID int64, owners []int64) error {
	for _, owner := range owners {
		if _, err := tx.ExecContext(ctx, `INSERT INTO naparnik_key_owners(key_id,user_id) VALUES(?,?)`, keyID, owner); err != nil {
			return err
		}
	}
	return nil
}

// keyColumns includes the current owner list for the outer naparnik_keys row.
const keyColumns = `id, name, key_hint, tariff_label, status, status_text, disabled, created_at, tool_rules_json,
	(SELECT json_group_array(user_id ORDER BY user_id) FROM naparnik_key_owners WHERE key_id=naparnik_keys.id)`
