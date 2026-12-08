import { describe, it, expect, vi } from "vitest";
import { SnapshotCache } from "./snapshot-cache.js";

describe("SnapshotCache", () => {
  it("rejects an invalid ttl", () => {
    expect(() => new SnapshotCache(-1)).toThrow(/ttlMs/);
    expect(() => new SnapshotCache(Number.NaN)).toThrow(/ttlMs/);
    expect(() => new SnapshotCache(Number.POSITIVE_INFINITY)).toThrow(/ttlMs/);
  });

  it("calls fetch once per key while fresh, again after expiry", async () => {
    vi.useFakeTimers();
    try {
      const cache = new SnapshotCache<number>(10);
      let calls = 0;
      const get = () => Promise.resolve(++calls);
      expect(await cache.get("k", get)).toBe(1);
      expect(await cache.get("k", get)).toBe(1);
      vi.advanceTimersByTime(11);
      expect(await cache.get("k", get)).toBe(2);
    } finally {
      vi.useRealTimers();
    }
  });

  it("keys are independent", async () => {
    const cache = new SnapshotCache<number>(1000);
    let calls = 0;
    await cache.get("a", () => Promise.resolve(++calls));
    await cache.get("b", () => Promise.resolve(++calls));
    expect(calls).toBe(2);
  });

  it("concurrent gets share one in-flight fetch", async () => {
    const cache = new SnapshotCache<number>(1000);
    const { promise, resolve } = Promise.withResolvers<number>();
    let calls = 0;
    const fetchOnce = () => {
      calls++;
      return promise;
    };
    const p1 = cache.get("k", fetchOnce);
    const p2 = cache.get("k", fetchOnce);
    resolve(7);
    expect(await Promise.all([p1, p2])).toEqual([7, 7]);
    expect(calls).toBe(1);
  });

  it("drops rejected fetches so retries hit the source", async () => {
    const cache = new SnapshotCache<number>(1000);
    await expect(cache.get("k", () => Promise.reject(new Error("boom")))).rejects.toThrow("boom");
    expect(await cache.get("k", () => Promise.resolve(1))).toBe(1);
  });

  it("a rejected stale fetch does not evict a newer entry", async () => {
    vi.useFakeTimers();
    try {
      const cache = new SnapshotCache<number>(5);
      const { promise, reject } = Promise.withResolvers<number>();
      const stale = cache.get("k", () => promise);
      vi.advanceTimersByTime(6); // stale, but still in flight
      await cache.get("k", () => Promise.resolve(2));
      reject(new Error("late boom"));
      await expect(stale).rejects.toThrow("late boom");
      // The newer entry must survive the late rejection of the older one.
      expect(await cache.get("k", () => Promise.resolve(99))).toBe(2);
    } finally {
      vi.useRealTimers();
    }
  });

  it("ttl <= 0 always refetches", async () => {
    const cache = new SnapshotCache<number>(0);
    let calls = 0;
    await cache.get("k", () => Promise.resolve(++calls));
    await cache.get("k", () => Promise.resolve(++calls));
    expect(calls).toBe(2);
  });

  it("clear() drops stored entries", async () => {
    const cache = new SnapshotCache<number>(1000);
    let calls = 0;
    await cache.get("k", () => Promise.resolve(++calls));
    cache.clear();
    await cache.get("k", () => Promise.resolve(++calls));
    expect(calls).toBe(2);
  });

  it("refresh fetches even while fresh and replaces the entry", async () => {
    const cache = new SnapshotCache<number>(60_000);
    let n = 0;
    const fetch = async () => ++n;
    expect(await cache.get("k", fetch)).toBe(1);
    expect(await cache.refresh("k", fetch)).toBe(2);
    expect(await cache.get("k", fetch)).toBe(2);
  });

  it("a rejected refresh is dropped, never replayed", async () => {
    const cache = new SnapshotCache<number>(60_000);
    await cache.get("k", async () => 1);
    await expect(cache.refresh("k", async () => Promise.reject(new Error("boom")))).rejects.toThrow("boom");
    expect(await cache.get("k", async () => 3)).toBe(3);
  });
});
