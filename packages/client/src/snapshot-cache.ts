// Single-flight TTL cache for key-addressed async fetches.
//
// `get` returns the stored promise while it is fresh; on a miss it starts the
// fetch and shares the in-flight promise, so concurrent callers for the same
// key trigger exactly one underlying call. A rejected fetch is dropped from
// the cache (and only if it is still the current entry — a newer fetch may
// have replaced it), so a transient failure is never replayed from memory.
//
// The cache stores whatever `fetch` resolves — a manifest snapshot, a parsed
// config — so entries are shared objects, not copies: consumers must treat
// them as read-only.
export class SnapshotCache<T> {
  private readonly entries = new Map<string, { value: Promise<T>; expiresAt: number }>();

  // ttlMs must be a finite number >= 0; 0 disables caching entirely: every
  // get() calls fetch().
  constructor(private readonly ttlMs: number) {
    if (!Number.isFinite(ttlMs) || ttlMs < 0) {
      throw new Error(`ttlMs must be a finite number >= 0; got ${ttlMs}`);
    }
  }

  get(key: string, fetch: () => Promise<T>): Promise<T> {
    if (this.ttlMs <= 0) return fetch();
    const now = Date.now();
    const hit = this.entries.get(key);
    if (hit !== undefined && hit.expiresAt > now) return hit.value;
    const entry = { value: fetch(), expiresAt: now + this.ttlMs };
    this.entries.set(key, entry);
    entry.value.catch(() => {
      if (this.entries.get(key) === entry) this.entries.delete(key);
    });
    return entry.value;
  }

  clear(): void {
    this.entries.clear();
  }
}
