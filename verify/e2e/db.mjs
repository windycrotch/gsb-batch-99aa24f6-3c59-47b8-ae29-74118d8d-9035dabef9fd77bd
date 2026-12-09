// Direct Postgres inspection via the verification container (independent of the
// HTTP/Socket paths) so assertions can verify persisted state.
import { execFileSync } from 'node:child_process';

const CONTAINER = process.env.PG_CONTAINER || 'swiftchat-verify-pg';
const PG_USER = process.env.POSTGRE_USER || 'swiftchat';
const PG_DB = process.env.POSTGRE_DB || 'swiftchat';

// Run a SQL query and return parsed JSON rows (wrap with json_agg).
export function pgJson(sql) {
  const wrapped = `SELECT COALESCE(json_agg(row_to_json(t)), '[]'::json) FROM (${sql}) t`;
  const out = execFileSync(
    'docker',
    ['exec', CONTAINER, 'psql', '-U', PG_USER, '-d', PG_DB, '-t', '-A', '-c', wrapped],
    { encoding: 'utf8', maxBuffer: 64 * 1024 * 1024 }
  );
  return JSON.parse(out.trim());
}

// Run a scalar SQL query returning the first column of the first row as string.
export function pgScalar(sql) {
  const out = execFileSync(
    'docker',
    ['exec', CONTAINER, 'psql', '-U', PG_USER, '-d', PG_DB, '-t', '-A', '-c', sql],
    { encoding: 'utf8', maxBuffer: 16 * 1024 * 1024 }
  );
  return out.trim();
}

export async function messageRows(roomId) {
  return pgJson(
    `SELECT message_id, message_content, sender_id, room_id, message_read_status,
            message_starred, message_type, "deletedAt" IS NOT NULL AS is_deleted,
            "deletedAt"
       FROM "MESSAGE" WHERE room_id = '${roomId}' ORDER BY "createdAt" ASC`
  );
}

export async function roomLastMessage(roomId) {
  return pgJson(
    `SELECT r.room_id, r.last_message_id, m.message_id AS existing_message_id,
            m.message_content, m."deletedAt" IS NOT NULL AS msg_deleted
       FROM "ROOM" r
       LEFT JOIN "MESSAGE" m ON m.message_id = r.last_message_id
      WHERE r.room_id = '${roomId}'`
  )[0];
}

export async function countMessages(roomId, { includeDeleted = true } = {}) {
  const delFilter = includeDeleted ? '' : 'AND "deletedAt" IS NULL';
  return Number(pgScalar(`SELECT count(*) FROM "MESSAGE" WHERE room_id = '${roomId}' ${delFilter}`));
}
