import { DatabaseSync } from 'node:sqlite';

// Commit the charge before version lookup or socket creation, even if either throws.
export function claim(file, now = Date.now()) {
  const db = new DatabaseSync(file);
  try {
    db.exec('BEGIN IMMEDIATE; CREATE TABLE IF NOT EXISTS attempts (at INTEGER NOT NULL)');
    db.prepare('DELETE FROM attempts WHERE at <= ?').run(now - 3600000);
    const { n, first, last } = db.prepare('SELECT count(*) n, min(at) first, max(at) last FROM attempts').get();
    const wait = Math.max(0, n ? last + 60000 - now : 0, n >= 3 ? first + 3600000 - now : 0);
    if (!wait) db.prepare('INSERT INTO attempts VALUES (?)').run(now);
    db.exec('COMMIT');
    return wait;
  } finally { db.close(); }
}
