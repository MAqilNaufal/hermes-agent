# Joined-group metadata

`GET /groups` preserves the array of `{ id, subject, size }` entries. All HTTP
callers share one in-flight participating-groups query per bridge process.
A successful complete response is validated and retained in memory for 300 seconds.
No expired or invalidated metadata is served. There is no eager prefill, timer,
per-group fetch, login or reconnect triggered by this endpoint.

Subject, membership, upsert and disconnect notifications invalidate the snapshot.
Invalidation never extends freshness or cancels a cooldown. Results racing an
invalidation are discarded. Baileys emits full `groups.update` during its own
participating-groups fetch; matching full notifications are accepted, conflicting
notifications are rejected. Events from an obsolete socket are ignored.

Refreshes are separated by at least 60 seconds. Rate errors use 15 minutes,
exponentially increasing to six hours. Other errors start at 60 seconds with the
same cap. A provided upstream Retry-After (seconds or HTTP date) can lengthen,
never shorten, that interval. Baileys rc13's binary-node error conversion retains
only text and numeric code, so a missing Retry-After is not evidence of an upstream
retry time; the 15-minute value is our conservative fallback.

Unavailable identity returns 429 (rate limit) or 503, with Retry-After and an error
object, never an empty success array or an upstream-error 500. A legitimate empty
participating-groups result remains an empty array. Callers must still validate
exact group ID and subject and reject unavailable or absent groups.

Only cooldown counters/deadline are atomically persisted to
`SESSION_DIR/group-list-cooldown.json` (0600). Membership and group names never go
to that file. Restart begins with no verified identity and retains the deadline.
Unreadable/corrupt cooldown state fails closed. `/health.groups` exposes only
counts, freshness, age, remaining retry delay and persistence-error status.

## Verification

Run `node --test scripts/whatsapp-bridge/group_cache.test.js` for fake-clock,
concurrency, notification-race, expiry, error/backoff and restart coverage.
The regression was first reproduced against the old deployed handler: 40
concurrent requests made 40 upstream queries instead of one.

Deploy the module and the import/constructor/bind/route/health integration
atomically within the operational restart window. The legacy live bridge may
contain unrelated local archiving/reaction features absent from the canonical
checkout: port only these integration points, never overwrite that whole file.
Restart only the owning bridge service once; preserve its auth/session directory.
Verify live script hash and counters, then make at most one upstream probe plus
one cached/suppressed request. No outbound test message is needed.

## Boundaries

Freshness bounds undelivered notifications to five minutes; delivered changes
invalidate immediately. This is not permanent membership authorization.
Independent caller caches can extend their own validation window and must be
reviewed separately. Baileys' internal dirty-group synchronization and direct
`/chat/:id` metadata queries are not counted or throttled by this endpoint cache.
External account-wide limits can therefore still occur.
