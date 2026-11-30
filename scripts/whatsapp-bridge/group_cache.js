import { readFileSync, writeFileSync, renameSync, existsSync } from 'node:fs';

const TTL = 5 * 60_000;
const RATE_DELAY = 15 * 60_000;
const MAX_DELAY = 6 * 60 * 60_000;
const MIN_DELAY = 60_000;

function retryDelay(error, now) {
  const value = error?.output?.headers?.['retry-after'] ?? error?.response?.headers?.['retry-after'];
  if (value === undefined) return 0;
  const seconds = Number(value);
  const delay = Number.isFinite(seconds) ? seconds * 1000 : Date.parse(value) - now;
  return Number.isFinite(delay) ? Math.max(0, delay) : 0;
}

// Only cooldown survives restart; never rehydrate membership from disk.
export function createGroupListCache({ now = Date.now, statePath } = {}) {
  let socket, snapshot = null, fetchedAt = 0, generation = 0, flight = null;
  let fullUpdates = [];
  let retryAt = 0, failures = 0, status = 503, stateError = false;
  const counts = { requests: 0, hits: 0, coalesced: 0, refreshes: 0, failures: 0, suppressed: 0 };
  if (statePath && existsSync(statePath)) {
    try {
      const saved = JSON.parse(readFileSync(statePath, 'utf8'));
      if (!Number.isFinite(saved.retryAt) || saved.retryAt < 0 ||
          !Number.isInteger(saved.failures) || saved.failures < 0 || ![429, 503].includes(saved.status)) {
        throw new Error('Invalid cooldown');
      }
      ({ retryAt, failures, status } = saved);
    } catch { stateError = true; }
  }
  function persist() {
    if (!statePath) return;
    try {
      const temporary = `${statePath}.tmp`;
      writeFileSync(temporary, JSON.stringify({ retryAt, failures, status }), { mode: 0o600 });
      renameSync(temporary, statePath);
    } catch { stateError = true; }
  }
  function unavailable() {
    return Object.assign(new Error(status === 429 ? 'Group metadata rate limited' : 'Verified group metadata unavailable'), {
      status: stateError ? 503 : status,
      retryAfter: Math.max(1, Math.ceil((retryAt - now()) / 1000)),
    });
  }
  function invalidate() {
    snapshot = null;
    generation++;
  }
  function bind(nextSocket) {
    socket = nextSocket;
    invalidate();
    const current = () => socket === nextSocket;
    nextSocket.ev.on('connection.update', ({ connection }) => {
      if (current() && connection === 'close') invalidate();
    });
    nextSocket.ev.on('groups.update', updates => {
      if (!current()) return;
      // Baileys emits full groups.update inside groupFetchAllParticipating itself.
      // Partial notifications invalidate; full fetch results are validated by get().
      if (!Array.isArray(updates) || updates.some(g => !Array.isArray(g?.participants))) invalidate();
      else if (!flight) invalidate();
      else fullUpdates.push(...updates);
    });
    for (const event of ['groups.upsert', 'group-participants.update']) {
      nextSocket.ev.on(event, () => { if (current()) invalidate(); });
    }
  }
  async function get() {
    counts.requests++;
    if (stateError || !socket) throw unavailable();
    if (snapshot && now() >= fetchedAt && now() - fetchedAt < TTL) {
      counts.hits++;
      return snapshot;
    }
    if (flight) { counts.coalesced++; return flight; }
    if (now() < retryAt) { counts.suppressed++; throw unavailable(); }
    const version = generation, source = socket;
    fullUpdates = [];
    counts.refreshes++;
    // Persist a minimum interval before I/O, including crashes and notification bursts.
    retryAt = now() + MIN_DELAY;
    persist();
    if (stateError) throw unavailable();
    flight = Promise.resolve().then(() => source.groupFetchAllParticipating()).then(all => {
      if (!all || typeof all !== 'object' || Array.isArray(all)) throw new Error('Invalid group list');
      const values = Object.entries(all).map(([id, g]) => {
        if (!g || g.id !== id || !/^\d+(?:-\d+)?@g\.us$/.test(id) ||
            typeof g.subject !== 'string' || !g.subject.trim() || !Array.isArray(g.participants)) {
          throw new Error('Invalid group metadata');
        }
        return Object.freeze({ id, subject: g.subject, size: g.participants.length });
      });
      if (version !== generation || source !== socket) throw new Error('Group metadata changed during refresh');
      if (fullUpdates.some(g => !all[g.id] || g.subject !== all[g.id].subject ||
          JSON.stringify(g.participants) !== JSON.stringify(all[g.id].participants))) {
        throw new Error('Conflicting group notification during refresh');
      }
      snapshot = Object.freeze(values);
      fetchedAt = now();
      failures = 0;
      status = 503;
      persist();
      if (stateError) { invalidate(); throw unavailable(); }
      return snapshot;
    }).catch(error => {
      counts.failures++;
      failures++;
      const limited = error?.message === 'rate-overlimit' || error?.output?.statusCode === 429 || error?.data === 429;
      status = limited ? 429 : 503;
      const delay = Math.min(MAX_DELAY, (limited ? RATE_DELAY : MIN_DELAY) * 2 ** Math.min(failures - 1, 10));
      retryAt = now() + Math.max(delay, retryDelay(error, now()));
      persist();
      throw unavailable();
    }).finally(() => { flight = null; fullUpdates = []; });
    return flight;
  }
  return {
    bind, get,
    health: () => ({ ...counts, ttlSeconds: TTL / 1000, fresh: !!snapshot && now() >= fetchedAt && now() - fetchedAt < TTL,
      ageSeconds: snapshot ? Math.floor((now() - fetchedAt) / 1000) : null,
      retryAfter: Math.max(0, Math.ceil((retryAt - now()) / 1000)), refreshing: !!flight, stateError }),
  };
}

export function installGroupListRoute(app, cache, connected) {
  app.get('/groups', async (_req, res) => {
    if (!connected()) return res.set('Retry-After', '60').status(503).json({ error: 'Not connected to WhatsApp' });
    try {
      return res.json(await cache.get());
    } catch (error) {
      return res.set('Retry-After', String(error.retryAfter || 60)).status(error.status || 503).json({ error: error.message });
    }
  });
}
