import { describe, it, expect, expectTypeOf, beforeEach, vi } from "vitest";
import { gzipSync } from "node:zlib";
import type { CanonicalEvent, CanonicalEntity, CanonicalRecord } from "@saga-sync/core";
import type { Store } from "@saga-sync/core";
import { ChunkArchive } from "@saga-sync/producer";
import { Manifest } from "@saga-sync/core";
import { Client, NotPublishedError, AmbiguousStreamError, StreamGapError, RecordKindError, MissingLogFieldsError } from "./client.js";
import type { StreamOptions, StreamTarget, LogWith } from "./client.js";
import { DigestMismatchError } from "./verify.js";
import { ChunkNotFoundError } from "./fetch.js";
import {
  generateKeyPair,
  signManifest,
  createSigner,
  verifyManifestSignature,
  ManifestSignatureError,
} from "@saga-sync/core";
import type { ManifestKeySigner } from "@saga-sync/core";
import "@saga-sync/core/secp256k1";

// Instrumented in-memory store: records gets/puts and tracks peak concurrent
// in-flight gets. `getDelayMs` holds gets open so overlap is observable.
class MemStore implements Store {
  readonly data = new Map<string, Buffer>();
  getCalls: string[] = [];
  putCalls: string[] = [];
  private inFlight = 0;
  maxInFlight = 0;
  constructor(private readonly getDelayMs = 0) {}
  async get(key: string): Promise<Buffer | null> {
    this.getCalls.push(key);
    this.inFlight++;
    this.maxInFlight = Math.max(this.maxInFlight, this.inFlight);
    try {
      if (this.getDelayMs > 0) await new Promise((r) => setTimeout(r, this.getDelayMs));
      return this.data.get(key) ?? null;
    } finally {
      this.inFlight--;
    }
  }
  async put(key: string, data: Buffer): Promise<void> {
    this.putCalls.push(key);
    this.data.set(key, Buffer.from(data));
  }
  async delete(key: string): Promise<void> {
    this.data.delete(key);
  }
  async list(prefix: string): Promise<string[]> {
    return [...this.data.keys()].filter((k) => k.startsWith(prefix));
  }
}

const event = (block: bigint, logIndex = 0): CanonicalEvent => ({
  contractAddress: "0x12d66f87a04a9e220743712ce6d9bb1b5616b8fc",
  eventTopic: "0xa945e51eec50ab98c161376f0db4cf2aeba3ec92755fe2fcd388bdbbb80ff196",
  topics: ["0xa945e51eec50ab98c161376f0db4cf2aeba3ec92755fe2fcd388bdbbb80ff196"],
  data: "0x",
  blockNumber: `0x${block.toString(16)}`,
  logIndex: `0x${logIndex.toString(16)}`,
});

const PID = "tornado-cash-1-eth-0.1";

// Publish N sealed chunks + an optional hot head into a store, returning the
// flat ordered event list for comparison.
async function publish(
  store: Store,
  sealedRanges: { from: bigint; to: bigint; events: CanonicalEvent[] }[],
  hot?: { from: bigint; to: bigint; events: CanonicalEvent[] },
  signer?: (bytes: Uint8Array) => `0x${string}`,
  signers?: ManifestKeySigner[],
): Promise<CanonicalEvent[]> {
  const archive = new ChunkArchive(store);
  const manifest = await Manifest.load(store, undefined, {
    ...(signer ? { signer } : {}),
    ...(signers ? { signers } : {}),
  });
  const all: CanonicalEvent[] = [];
  for (const r of sealedRanges) {
    const meta = await archive.seal(PID, r.events, { from: r.from, to: r.to });
    await manifest.appendChunk(PID, meta);
    all.push(...r.events);
  }
  if (hot) {
    const meta = await archive.writeHotHead(PID, hot.events, { from: hot.from, to: hot.to });
    await manifest.setHotHead(PID, meta);
    all.push(...hot.events);
  }
  await manifest.flush();
  return all;
}

async function collect(it: AsyncIterable<CanonicalEvent>): Promise<CanonicalEvent[]> {
  const out: CanonicalEvent[] = [];
  for await (const e of it) out.push(e);
  return out;
}

describe("Client", () => {
  let source: MemStore;
  beforeEach(() => {
    source = new MemStore();
  });

  it("fetchManifest parses the published manifest", async () => {
    await publish(source, [{ from: 1n, to: 2n, events: [event(1n)] }]);
    const client = new Client({ source });
    const manifest = await client.fetchManifest();
    expect(manifest.sealedChunks(PID)).toHaveLength(1);
  });

  it("streamEvents yields all events in block order across chunks + hot head", async () => {
    const expected = await publish(
      source,
      [
        { from: 1n, to: 3n, events: [event(1n), event(2n)] },
        { from: 3n, to: 5n, events: [event(3n), event(4n)] },
      ],
      { from: 5n, to: 7n, events: [event(5n), event(6n)] },
    );
    const client = new Client({ source });
    expect(await collect(client.streamEvents(PID))).toEqual(expected);
  });

  it("works with sealed chunks only (no hot head)", async () => {
    const expected = await publish(source, [{ from: 1n, to: 2n, events: [event(1n)] }]);
    const client = new Client({ source });
    expect(await collect(client.streamEvents(PID))).toEqual(expected);
  });

  it("block-range filter skips out-of-window sealed chunks without fetching them", async () => {
    await publish(source, [
      { from: 0n, to: 10n, events: [event(5n)] },
      { from: 10n, to: 20n, events: [event(15n)] },
      { from: 20n, to: 30n, events: [event(25n)] },
    ]);
    const client = new Client({ source });
    source.getCalls = [];
    const got = await collect(client.streamEvents(PID, { fromBlock: 10n, toBlock: 20n }));
    expect(got.map((e) => e.blockNumber)).toEqual(["0xf"]);
    // index.json + the one in-window chunk only; the two out-of-window chunks
    // were never fetched.
    const chunkGets = source.getCalls.filter((k) => k !== "index.json");
    expect(chunkGets).toHaveLength(1);
  });

  it("drops straddling-chunk events outside the window, sealed and hot", async () => {
    await publish(
      source,
      [{ from: 0n, to: 10n, events: [event(2n), event(8n)] }],
      { from: 10n, to: 20n, events: [event(12n), event(18n)] },
    );
    const client = new Client({ source });
    // Half-open [8, 12): the straddling sealed chunk keeps 0x8 and sheds 0x2;
    // the straddling hot head contributes nothing (0xc is the exclusive end).
    const got = await collect(client.streamEvents(PID, { fromBlock: 8n, toBlock: 12n }));
    expect(got.map((e) => e.blockNumber)).toEqual(["0x8"]);
  });

  it("cache: second run reads sealed chunks from cache, re-fetches the hot head", async () => {
    await publish(
      source,
      [{ from: 1n, to: 3n, events: [event(1n), event(2n)] }],
      { from: 3n, to: 5n, events: [event(3n)] },
    );
    const cache = new MemStore();
    const client = new Client({ source, cache });

    const first = await collect(client.streamEvents(PID));
    expect(cache.putCalls).toContain(`${PID}-[0x1,0x3).jsonl.gz`); // sealed chunk cached
    expect(cache.putCalls.some((k) => k.includes(".hot."))).toBe(false); // hot head not cached

    source.getCalls = [];
    const second = await collect(client.streamEvents(PID));
    expect(second).toEqual(first);
    // second run: manifest + hot head from source, sealed chunk from cache.
    const sealedGetsFromSource = source.getCalls.filter(
      (k) => k.endsWith(".jsonl.gz") && !k.includes(".hot."),
    );
    expect(sealedGetsFromSource).toHaveLength(0);
    expect(source.getCalls.some((k) => k.includes(".hot."))).toBe(true);
  });

  it("respects the concurrency cap on parallel fetches", async () => {
    const ranges = Array.from({ length: 6 }, (_, i) => ({
      from: BigInt(i),
      to: BigInt(i + 1),
      events: [event(BigInt(i))],
    }));
    const slow = new MemStore(20);
    await publish(slow, ranges);
    const client = new Client({ source: slow, concurrency: 2 });
    slow.maxInFlight = 0;
    await collect(client.streamEvents(PID));
    expect(slow.maxInFlight).toBeLessThanOrEqual(2);
    expect(slow.maxInFlight).toBeGreaterThan(1); // actually parallelized
  });

  it("surfaces a digest mismatch from the iterator", async () => {
    await publish(source, [{ from: 1n, to: 2n, events: [event(1n)] }]);
    // Replace the chunk with a *valid* gzip of different content, so the gzip
    // wrapper decodes cleanly but the recomputed sha256 won't match the manifest.
    const key = [...source.data.keys()].find((k) => k.endsWith(".jsonl.gz"))!;
    source.data.set(key, gzipSync(Buffer.from("tampered\n")));
    const client = new Client({ source });
    await expect(collect(client.streamEvents(PID))).rejects.toThrow(DigestMismatchError);
  });

  it("rejects a non-positive concurrency", () => {
    expect(() => new Client({ source, concurrency: 0 })).toThrow(/concurrency/);
  });

  it("rejects an invalid manifestTtlMs", () => {
    expect(() => new Client({ source, manifestTtlMs: -1 })).toThrow(/ttlMs/);
  });

  describe("streamEvents gap guard", () => {
    // Seal chunk [from,to) with a single event, appending it as given —
    // arbitrary ranges stage a non-contiguous publication.
    async function sealChunk(from: bigint, to: bigint): Promise<void> {
      const archive = new ChunkArchive(source);
      const manifest = await Manifest.load(source);
      const meta = await archive.seal(PID, [event(from)], { from, to });
      await manifest.appendChunk(PID, meta);
      await manifest.flush();
    }

    it("throws StreamGapError when the sealed chain has a hole in the window", async () => {
      await sealChunk(1n, 2n);
      await sealChunk(5n, 6n); // [2,5) never published
      const client = new Client({ source });
      await expect(collect(client.streamEvents(PID))).rejects.toThrow(StreamGapError);
      await expect(collect(client.streamEvents(PID))).rejects.toThrow(/\[0x2,0x5\)/);
    });

    it("a window fully inside a covered range still streams past a distant gap", async () => {
      await sealChunk(1n, 2n);
      await sealChunk(5n, 6n);
      const client = new Client({ source });
      const got = await collect(client.streamEvents(PID, { fromBlock: 1n, toBlock: 2n }));
      expect(got.map((e) => e.blockNumber)).toEqual(["0x1"]);
    });

    it("throws on a non-adjacent sealed-to-hot seam", async () => {
      await sealChunk(1n, 2n);
      const archive = new ChunkArchive(source);
      const manifest = await Manifest.load(source);
      const hot = await archive.writeHotHead(PID, [event(9n)], { from: 9n, to: 10n });
      await manifest.setHotHead(PID, hot);
      await manifest.flush();
      const client = new Client({ source });
      await expect(collect(client.streamEvents(PID))).rejects.toThrow(/\[0x2,0x9\)/);
    });

  });

  describe("post-crash sealed/hot overlap", () => {
    // The producer sealed [1,9) but crashed before clearing the hot head
    // [5,10), so blocks 5..8 are served twice. Not a gap, and not duplicated:
    // sealed is authoritative, the hot head contributes only blocks >= 9.
    beforeEach(async () => {
      await publish(
        source,
        [{ from: 1n, to: 9n, events: [event(1n), event(5n), event(8n)] }],
        { from: 5n, to: 10n, events: [event(5n), event(8n), event(9n)] },
      );
    });

    it("emits each overlapped record once, from the sealed chunk", async () => {
      const got = await collect(new Client({ source }).streamEvents(PID));
      expect(got.map((e) => e.blockNumber)).toEqual(["0x1", "0x5", "0x8", "0x9"]);
    });

    it("dedupes inside a window that straddles the seam", async () => {
      const got = await collect(
        new Client({ source }).streamEvents(PID, { fromBlock: 6n, toBlock: 10n }),
      );
      expect(got.map((e) => e.blockNumber)).toEqual(["0x8", "0x9"]);
    });

    it("does not fetch the hot head for a window that ends inside sealed coverage", async () => {
      // Window [1,9) ends at sealedTo: every in-window hot record would be skipped.
      source.getCalls = [];
      const got = await collect(new Client({ source }).streamEvents(PID, { toBlock: 9n }));
      expect(got.map((e) => e.blockNumber)).toEqual(["0x1", "0x5", "0x8"]);
      expect(source.getCalls.filter((k) => k.includes(".hot."))).toEqual([]);
    });

    it("does not fetch a hot head wholly inside sealed coverage", async () => {
      // Seal [9,12) on top: the hot head [5,10) is now entirely covered.
      const archive = new ChunkArchive(source);
      const manifest = await Manifest.load(source);
      await manifest.appendChunk(PID, await archive.seal(PID, [event(9n)], { from: 9n, to: 12n }));
      await manifest.flush();
      source.getCalls = [];
      const got = await collect(new Client({ source }).streamEvents(PID));
      expect(got.map((e) => e.blockNumber)).toEqual(["0x1", "0x5", "0x8", "0x9"]);
      expect(source.getCalls.filter((k) => k.includes(".hot."))).toEqual([]);
    });
  });

  describe("kind (record-kind assertion)", () => {
    const ENTITY_PID = "railgun-1-ops";
    const op = (block: bigint): CanonicalEntity => ({
      entity: "railgun-operation",
      blockNumber: `0x${block.toString(16)}`,
      transactionIndex: "0x0",
      opIndex: "0x0",
    });
    // Seal one chunk per range (and an optional hot head) for any record kind.
    async function publishRecords(
      id: string,
      sealed: { from: bigint; to: bigint; records: CanonicalRecord[] }[],
      hot?: { from: bigint; to: bigint; records: CanonicalRecord[] },
    ): Promise<void> {
      const archive = new ChunkArchive(source);
      const manifest = await Manifest.load(source);
      for (const r of sealed) {
        await manifest.appendChunk(id, await archive.seal(id, r.records, { from: r.from, to: r.to }));
      }
      if (hot) {
        await manifest.setHotHead(id, await archive.writeHotHead(id, hot.records, { from: hot.from, to: hot.to }));
      }
      await manifest.flush();
    }
    async function caught(it: AsyncIterable<unknown>): Promise<unknown> {
      try {
        for await (const _ of it) void _;
      } catch (e) {
        return e;
      }
      return undefined;
    }

    it("kind 'log' yields a log stream, typed as CanonicalEvent", async () => {
      await publish(source, [{ from: 1n, to: 3n, events: [event(1n), event(2n)] }]);
      const out: CanonicalEvent[] = [];
      for await (const e of new Client({ source }).streamEvents(PID, { kind: "log" })) {
        expectTypeOf(e).toEqualTypeOf<CanonicalEvent>();
        out.push(e);
      }
      expect(out.map((e) => e.blockNumber)).toEqual(["0x1", "0x2"]);
    });

    it("kind 'entity' yields an entity stream, typed as CanonicalEntity", async () => {
      await publishRecords(ENTITY_PID, [{ from: 1n, to: 3n, records: [op(1n), op(2n)] }]);
      const out: CanonicalEntity[] = [];
      for await (const e of new Client({ source }).streamEvents(ENTITY_PID, { kind: "entity" })) {
        expectTypeOf(e).toEqualTypeOf<CanonicalEntity>();
        out.push(e);
      }
      expect(out.map((e) => e.entity)).toEqual(["railgun-operation", "railgun-operation"]);
    });

    it("kind 'log' throws RecordKindError on an entity stream", async () => {
      await publishRecords(ENTITY_PID, [{ from: 1n, to: 3n, records: [op(1n)] }]);
      const err = await caught(new Client({ source }).streamEvents(ENTITY_PID, { kind: "log" }));
      expect(err).toBeInstanceOf(RecordKindError);
      expect(err).toMatchObject({ protocolId: ENTITY_PID, expected: "log", found: "railgun-operation" });
    });

    it("kind 'entity' throws RecordKindError on a log stream", async () => {
      await publish(source, [{ from: 1n, to: 2n, events: [event(1n)] }]);
      const err = await caught(new Client({ source }).streamEvents(PID, { kind: "entity" }));
      expect(err).toBeInstanceOf(RecordKindError);
      expect(err).toMatchObject({ protocolId: PID, expected: "entity", found: "log" });
    });

    it("throws on a wrong-kind record outside the window, which the window would hide", async () => {
      // The chunk [1,10) is fetched for the window [5,10); its entity at block 1
      // is out of window but still proves the stream is the wrong kind.
      await publishRecords(ENTITY_PID, [{ from: 1n, to: 10n, records: [op(1n)] }]);
      const err = await caught(
        new Client({ source }).streamEvents(ENTITY_PID, { kind: "log", fromBlock: 5n }),
      );
      expect(err).toBeInstanceOf(RecordKindError);
    });

    it("throws on a wrong-kind record in the hot head", async () => {
      await publishRecords(ENTITY_PID, [], { from: 1n, to: 3n, records: [op(1n)] });
      const err = await caught(new Client({ source }).streamEvents(ENTITY_PID, { kind: "log" }));
      expect(err).toBeInstanceOf(RecordKindError);
    });

    it("without kind, an entity stream streams as before", async () => {
      await publishRecords(ENTITY_PID, [{ from: 1n, to: 3n, records: [op(1n), op(2n)] }]);
      const out: CanonicalRecord[] = [];
      for await (const e of new Client({ source }).streamEvents(ENTITY_PID)) {
        expectTypeOf(e).toEqualTypeOf<CanonicalRecord>();
        out.push(e);
      }
      expect(out).toHaveLength(2);
    });

    it.each([
      ["an address selector", { address: event(1n).contractAddress }, {}],
      ["addresses", PID, { addresses: [event(1n).contractAddress] }],
      ["eventTopics", PID, { eventTopics: [event(1n).eventTopic] }],
    ] as [string, StreamTarget, StreamOptions][])("kind 'entity' with %s throws up front", async (_, target, extra) => {
      await publish(source, [{ from: 1n, to: 2n, events: [event(1n)] }]);
      const err = await caught(
        new Client({ source }).streamEvents(target, { kind: "entity", ...extra }),
      );
      expect(err).toBeInstanceOf(Error);
      expect((err as Error).message).toMatch(/kind 'entity' cannot be combined/);
    });
  });

  describe("requireLogFields", () => {
    const TX = `0x${"ab".repeat(32)}` as const;
    // Publish one chunk; `withTxHash` declares transactionHash (the /v2 shape).
    async function publishLogs(withTxHash: boolean): Promise<void> {
      const archive = new ChunkArchive(source);
      const manifest = await Manifest.load(source);
      if (withTxHash) await manifest.setProtocolMeta(PID, { extraLogFields: ["transactionHash"] });
      const events = [1n, 2n].map((b) =>
        withTxHash ? { ...event(b), transactionHash: TX } : event(b),
      );
      await manifest.appendChunk(PID, await archive.seal(PID, events, { from: 1n, to: 3n }));
      await manifest.flush();
    }
    async function caught(it: AsyncIterable<unknown>): Promise<unknown> {
      try {
        for await (const _ of it) void _;
      } catch (e) {
        return e;
      }
      return undefined;
    }

    it("streams a stream that declares the field, typed as present with kind 'log'", async () => {
      await publishLogs(true);
      const hashes: string[] = [];
      const stream = new Client({ source }).streamEvents(PID, {
        kind: "log",
        requireLogFields: ["transactionHash"],
      });
      for await (const e of stream) {
        expectTypeOf(e).toEqualTypeOf<LogWith<"transactionHash">>();
        expectTypeOf(e.transactionHash).toEqualTypeOf<`0x${string}`>();
        hashes.push(e.transactionHash);
      }
      expect(hashes).toEqual([TX, TX]);
    });

    it("throws MissingLogFieldsError before any chunk fetch when the stream lacks the field", async () => {
      await publishLogs(false);
      source.getCalls = [];
      const err = await caught(
        new Client({ source }).streamEvents(PID, { kind: "log", requireLogFields: ["transactionHash"] }),
      );
      expect(err).toBeInstanceOf(MissingLogFieldsError);
      expect(err).toMatchObject({ protocolId: PID, missing: ["transactionHash"], declared: [] });
      expect(source.getCalls).toEqual(["index.json"]);
    });

    it("checks at runtime without kind, too", async () => {
      await publishLogs(false);
      const err = await caught(
        new Client({ source }).streamEvents(PID, { requireLogFields: ["transactionHash"] }),
      );
      expect(err).toBeInstanceOf(MissingLogFieldsError);
    });

    it("an empty list requires nothing", async () => {
      await publishLogs(false);
      const err = await caught(new Client({ source }).streamEvents(PID, { kind: "log", requireLogFields: [] }));
      expect(err).toBeUndefined();
    });

    it("throws up front with kind 'entity'", async () => {
      await publishLogs(true);
      const err = await caught(
        new Client({ source }).streamEvents(PID, { kind: "entity", requireLogFields: ["transactionHash"] }),
      );
      expect((err as Error).message).toMatch(/kind 'entity' cannot be combined/);
    });
  });

  describe("hot head gone from an outdated snapshot", () => {
    // Snapshot A: sealed [1,5) + hot [5,9). The client caches A (manifestTtlMs).
    // Then a producer run seals [5,12), publishes hot [12,15) and deletes A's
    // hot file, so A's hot head 404s.
    let client: Client;
    let staleHot: string;
    beforeEach(async () => {
      await publish(
        source,
        [{ from: 1n, to: 5n, events: [event(1n), event(3n)] }],
        { from: 5n, to: 9n, events: [event(5n), event(7n)] },
      );
      client = new Client({ source, manifestTtlMs: 60_000 });
      await client.coverage(PID); // caches snapshot A
      staleHot = (await client.fetchManifest()).hotHead(PID)!.file;
    });
    const advanceProducer = async (): Promise<void> => {
      await publish(
        source,
        [{ from: 5n, to: 12n, events: [event(5n), event(7n), event(10n)] }],
        { from: 12n, to: 15n, events: [event(13n)] },
      );
      source.data.delete(staleHot);
    };

    it("resumes from a fresh manifest, each record once, capped at the snapshot's coverage", async () => {
      await advanceProducer();
      const got = await collect(client.streamEvents(PID));
      // 10 and 13 are past A's coverage end (9): the caller sized its stream by A.
      expect(got.map((e) => e.blockNumber)).toEqual(["0x1", "0x3", "0x5", "0x7"]);
    });

    it("honors an explicit toBlock when resuming", async () => {
      await advanceProducer();
      const got = await collect(client.streamEvents(PID, { toBlock: 7n }));
      expect(got.map((e) => e.blockNumber)).toEqual(["0x1", "0x3", "0x5"]);
    });

    it("makes the fresh manifest the cached snapshot", async () => {
      await advanceProducer();
      await collect(client.streamEvents(PID));
      expect((await client.coverage(PID)).lastCoveredBlock).toBe(15n);
    });

    it("rethrows ChunkNotFoundError after one refresh when the manifest has not moved", async () => {
      // The CDN still serves A: the hot file is gone but no newer manifest is visible.
      source.data.delete(staleHot);
      source.getCalls = [];
      await expect(collect(client.streamEvents(PID))).rejects.toBeInstanceOf(ChunkNotFoundError);
      expect(source.getCalls.filter((k) => k === "index.json")).toHaveLength(1);
    });
  });

  describe("manifest snapshot cache (manifestTtlMs)", () => {
    it("shares one index.json fetch across sequential and concurrent calls", async () => {
      await publish(source, [{ from: 1n, to: 2n, events: [event(1n)] }]);
      const client = new Client({ source, manifestTtlMs: 60_000 });
      source.getCalls = [];
      const [a, b] = await Promise.all([client.coverage(PID), client.coverage(PID)]);
      await client.listProtocols();
      expect(source.getCalls.filter((k) => k === "index.json")).toHaveLength(1);
      expect(a).toEqual(b);
    });

    it("serves a fresh snapshot after the TTL expires", async () => {
      // Fake clock: the TTL is a Date.now() deadline, so time can be advanced
      // deterministically instead of slept through.
      vi.useFakeTimers();
      try {
        await publish(source, [{ from: 1n, to: 2n, events: [event(1n)] }]);
        const client = new Client({ source, manifestTtlMs: 5 });
        expect((await client.coverage(PID)).lastCoveredBlock).toBe(2n);
        vi.advanceTimersByTime(6);
        await publish(source, [
          { from: 1n, to: 2n, events: [event(1n)] },
          { from: 2n, to: 3n, events: [event(2n)] },
        ]);
        expect((await client.coverage(PID)).lastCoveredBlock).toBe(3n);
      } finally {
        vi.useRealTimers();
      }
    });

    it("does not cache failures", async () => {
      const client = new Client({ source, manifestTtlMs: 60_000 });
      await expect(client.fetchManifest()).rejects.toThrow(/manifest not found/);
      await publish(source, [{ from: 1n, to: 2n, events: [event(1n)] }]);
      expect((await client.coverage(PID)).protocolId).toBe(PID);
    });

    it("keeps coverage and stream on the same snapshot", async () => {
      await publish(source, [{ from: 1n, to: 2n, events: [event(1n)] }]);
      const client = new Client({ source, manifestTtlMs: 60_000 });
      const before = (await client.coverage(PID)).lastCoveredBlock;
      // A new publication lands after coverage was read: the stream still uses
      // the SAME snapshot (no second index.json fetch, no disagreement).
      await publish(source, [
        { from: 1n, to: 2n, events: [event(1n)] },
        { from: 2n, to: 3n, events: [event(2n)] },
      ]);
      const got = await collect(client.streamEvents(PID));
      expect(got).toHaveLength(1);
      expect(before).toBe(2n);
    });
  });

  describe("streamEvents address filter", () => {
    const ADDR_A = "0x12d66f87a04a9e220743712ce6d9bb1b5616b8fc" as const;
    const ADDR_B = "0x47ce0c6ed5b0ce3d3a51fdb1c52dc66a7c3c2936" as const;
    const evAt = (addr: string, block: bigint): CanonicalEvent => ({
      ...event(block),
      contractAddress: addr as `0x${string}`,
    });

    it("keeps only events from the requested addresses (sealed + hot)", async () => {
      await publish(
        source,
        [{ from: 1n, to: 3n, events: [evAt(ADDR_A, 1n), evAt(ADDR_B, 2n)] }],
        { from: 3n, to: 5n, events: [evAt(ADDR_A, 3n), evAt(ADDR_B, 4n)] },
      );
      const client = new Client({ source });
      const got = await collect(client.streamEvents(PID, { addresses: [ADDR_A] }));
      expect(got.map((e) => e.blockNumber)).toEqual(["0x1", "0x3"]);
      expect(got.every((e) => e.contractAddress === ADDR_A)).toBe(true);
    });

    it("matches addresses case-insensitively", async () => {
      await publish(source, [{ from: 1n, to: 2n, events: [evAt(ADDR_A, 1n)] }]);
      const client = new Client({ source });
      const upper = ADDR_A.toUpperCase() as `0x${string}`;
      const got = await collect(client.streamEvents(PID, { addresses: [upper] }));
      expect(got).toHaveLength(1);
    });

    it("throws when a requested address is not tracked by the stream", async () => {
      const archive = new ChunkArchive(source);
      const manifest = await Manifest.load(source);
      await manifest.setProtocolMeta(PID, { trackedAddresses: [ADDR_A] });
      const meta = await archive.seal(PID, [evAt(ADDR_A, 1n)], { from: 1n, to: 2n });
      await manifest.appendChunk(PID, meta);
      await manifest.flush();
      const client = new Client({ source });
      await expect(collect(client.streamEvents(PID, { addresses: [ADDR_B] }))).rejects.toThrow(
        /does not track/,
      );
    });
  });

  describe("streamEvents by address selector", () => {
    const ADDR_A = "0x12d66f87a04a9e220743712ce6d9bb1b5616b8fc" as const;
    const ADDR_B = "0x47ce0c6ed5b0ce3d3a51fdb1c52dc66a7c3c2936" as const;
    const evAt = (addr: string, block: bigint): CanonicalEvent => ({
      ...event(block),
      contractAddress: addr as `0x${string}`,
    });

    // Seal one chunk for `id`, tagging the stream's metadata (address + chain).
    async function publishStream(
      id: string,
      addr: string,
      chainId: `0x${string}`,
      events: CanonicalEvent[],
    ): Promise<void> {
      const archive = new ChunkArchive(source);
      const manifest = await Manifest.load(source);
      await manifest.setProtocolMeta(id, {
        chainId,
        trackedAddresses: [addr as `0x${string}`],
      });
      const meta = await archive.seal(id, events, { from: 1n, to: 10n });
      await manifest.appendChunk(id, meta);
      await manifest.flush();
    }

    it("resolves an address to its stream and yields only that address's events", async () => {
      await publishStream("tornado-cash-1-eth-0.1", ADDR_A, "0x1", [evAt(ADDR_A, 1n)]);
      await publishStream("tornado-cash-1-dai-100", ADDR_B, "0x1", [evAt(ADDR_B, 2n)]);
      const client = new Client({ source });
      const got = await collect(client.streamEvents({ address: ADDR_A }));
      expect(got.map((e) => e.blockNumber)).toEqual(["0x1"]);
      expect(got.every((e) => e.contractAddress === ADDR_A)).toBe(true);
    });

    it("resolveProtocolId returns the matching id", async () => {
      await publishStream("tornado-cash-1-eth-0.1", ADDR_A, "0x1", [evAt(ADDR_A, 1n)]);
      const client = new Client({ source });
      expect(await client.resolveProtocolId({ address: ADDR_A })).toBe("tornado-cash-1-eth-0.1");
    });

    it("coverage resolves a selector and reports both ends (end exclusive)", async () => {
      await publishStream("tornado-cash-1-eth-0.1", ADDR_A, "0x1", [evAt(ADDR_A, 1n)]);
      const client = new Client({ source });
      expect(await client.coverage({ address: ADDR_A })).toEqual({
        protocolId: "tornado-cash-1-eth-0.1",
        firstCoveredBlock: 1n,
        lastCoveredBlock: 10n, // sealed [1,10): 9 is the last block with data
      });
    });

    it("matches the address case-insensitively and honors the chainId guard", async () => {
      await publishStream("tornado-cash-1-eth-0.1", ADDR_A, "0x1", [evAt(ADDR_A, 1n)]);
      const client = new Client({ source });
      const got = await collect(
        client.streamEvents({ address: ADDR_A.toUpperCase() as `0x${string}`, chainId: "0x01" }),
      );
      expect(got).toHaveLength(1);
    });

    it("throws NotPublishedError when no stream tracks the address", async () => {
      await publishStream("tornado-cash-1-eth-0.1", ADDR_A, "0x1", [evAt(ADDR_A, 1n)]);
      const client = new Client({ source });
      await expect(collect(client.streamEvents({ address: ADDR_B }))).rejects.toThrow(
        NotPublishedError,
      );
    });

    it("throws on a chainId mismatch (guards the wrong bucket)", async () => {
      await publishStream("tornado-cash-1-eth-0.1", ADDR_A, "0x1", [evAt(ADDR_A, 1n)]);
      const client = new Client({ source });
      await expect(
        collect(client.streamEvents({ address: ADDR_A, chainId: "0xaa36a7" })),
      ).rejects.toThrow(NotPublishedError);
    });

    it("throws AmbiguousStreamError when the address matches multiple streams", async () => {
      await publishStream("tornado-cash-1-eth-0.1", ADDR_A, "0x1", [evAt(ADDR_A, 1n)]);
      await publishStream("railgun-1-main", ADDR_A, "0x1", [evAt(ADDR_A, 2n)]);
      const client = new Client({ source });
      await expect(collect(client.streamEvents({ address: ADDR_A }))).rejects.toThrow(
        AmbiguousStreamError,
      );
    });

    it("does not report a missing manifest as NotPublishedError", async () => {
      // The whole point of the typed error: a consumer that catches
      // NotPublishedError to fall back to the chain must NOT also catch
      // "the source is unreachable / unsigned / corrupt".
      const client = new Client({ source }); // nothing published
      const attempt = client.resolveProtocolId({ address: ADDR_A });
      await expect(attempt).rejects.toThrow(/manifest not found/);
      await expect(client.resolveProtocolId({ address: ADDR_A })).rejects.not.toThrow(
        NotPublishedError,
      );
    });

    it("rejects combining a selector with opts.addresses", async () => {
      await publishStream("tornado-cash-1-eth-0.1", ADDR_A, "0x1", [evAt(ADDR_A, 1n)]);
      const client = new Client({ source });
      await expect(
        collect(client.streamEvents({ address: ADDR_A }, { addresses: [ADDR_A] })),
      ).rejects.toThrow(/not opts\.addresses/);
    });
  });

  describe("streamEvents eventTopics filter", () => {
    const DEP = "0xa945e51eec50ab98c161376f0db4cf2aeba3ec92755fe2fcd388bdbbb80ff196" as const;
    const WD = "0xe9e508bad6d4c3227e881ca19068f099da81b5164dd6d62b2eaf1e8bc6c34931" as const;
    const evTopic = (topic: string, block: bigint): CanonicalEvent => ({
      ...event(block),
      eventTopic: topic as `0x${string}`,
      topics: [topic as `0x${string}`],
    });

    it("keeps only events of the requested topic (sealed + hot)", async () => {
      await publish(
        source,
        [{ from: 1n, to: 3n, events: [evTopic(DEP, 1n), evTopic(WD, 2n)] }],
        { from: 3n, to: 5n, events: [evTopic(DEP, 3n), evTopic(WD, 4n)] },
      );
      const client = new Client({ source });
      const got = await collect(client.streamEvents(PID, { eventTopics: [DEP] }));
      expect(got.map((e) => e.blockNumber)).toEqual(["0x1", "0x3"]);
      expect(got.every((e) => e.eventTopic === DEP)).toBe(true);
    });

    it("combines with the address filter (both must match)", async () => {
      const ADDR_A = "0x12d66f87a04a9e220743712ce6d9bb1b5616b8fc";
      await publish(source, [
        {
          from: 1n,
          to: 4n,
          events: [
            { ...evTopic(DEP, 1n), contractAddress: ADDR_A as `0x${string}` },
            { ...evTopic(WD, 2n), contractAddress: ADDR_A as `0x${string}` },
          ],
        },
      ]);
      const client = new Client({ source });
      const got = await collect(
        client.streamEvents(PID, { addresses: [ADDR_A as `0x${string}`], eventTopics: [WD] }),
      );
      expect(got.map((e) => e.blockNumber)).toEqual(["0x2"]);
    });

    it("throws when a requested topic is not tracked by the stream", async () => {
      const archive = new ChunkArchive(source);
      const manifest = await Manifest.load(source);
      await manifest.setProtocolMeta(PID, { trackedEventTopics: [DEP] });
      const meta = await archive.seal(PID, [evTopic(DEP, 1n)], { from: 1n, to: 2n });
      await manifest.appendChunk(PID, meta);
      await manifest.flush();
      const client = new Client({ source });
      await expect(collect(client.streamEvents(PID, { eventTopics: [WD] }))).rejects.toThrow(
        /does not track/,
      );
    });
  });

  describe("manifest signature verification", () => {
    const sign = (sk: string) => (bytes: Uint8Array) => signManifest(bytes, sk);

    it("streams when the signature matches the configured public key", async () => {
      const { secretKey, publicKey } = generateKeyPair();
      const all = await publish(source, [{ from: 1n, to: 2n, events: [event(1n)] }], undefined, sign(secretKey));
      const client = new Client({ source, publicKey });
      expect(await collect(client.streamEvents(PID))).toEqual(all);
    });

    it("skips verification when no publicKey is configured (opt-in)", async () => {
      // Signed manifest, but a client without a publicKey simply skips the check.
      const { secretKey } = generateKeyPair();
      await publish(source, [{ from: 1n, to: 2n, events: [event(1n)] }], undefined, sign(secretKey));
      const client = new Client({ source }); // no publicKey
      await expect(collect(client.streamEvents(PID))).resolves.toHaveLength(1);
    });

    it("rejects when the manifest was signed by a different key", async () => {
      const signer = generateKeyPair();
      const attackerSees = generateKeyPair();
      await publish(source, [{ from: 1n, to: 2n, events: [event(1n)] }], undefined, sign(signer.secretKey));
      const client = new Client({ source, publicKey: attackerSees.publicKey });
      await expect(collect(client.streamEvents(PID))).rejects.toThrow(ManifestSignatureError);
    });

    it("verifies a multi-algorithm manifest with EITHER key alone", async () => {
      const ed = generateKeyPair("ed25519");
      const k1 = generateKeyPair("secp256k1");
      const signers = [createSigner(ed.secretKey, "ed25519"), createSigner(k1.secretKey, "secp256k1")];
      const all = await publish(
        source,
        [{ from: 1n, to: 2n, events: [event(1n)] }],
        undefined,
        undefined,
        signers,
      );
      for (const publicKey of [ed.publicKey, k1.publicKey]) {
        const client = new Client({ source, publicKey });
        expect(await collect(client.streamEvents(PID))).toEqual(all);
      }
      // And with both pinned at once.
      const both = new Client({ source, publicKey: [ed.publicKey, k1.publicKey] });
      expect(await collect(both.streamEvents(PID))).toEqual(all);
    });

    it("rejects a tampered manifest even though two signatures are present", async () => {
      const ed = generateKeyPair("ed25519");
      const k1 = generateKeyPair("secp256k1");
      await publish(source, [{ from: 1n, to: 2n, events: [event(1n)] }], undefined, undefined, [
        createSigner(ed.secretKey, "ed25519"),
        createSigner(k1.secretKey, "secp256k1"),
      ]);
      const tampered = Buffer.from(
        (await source.get("index.json"))!.toString("utf8").replace("0x1", "0x9"),
      );
      await source.put("index.json", tampered);
      const client = new Client({ source, publicKey: [ed.publicKey, k1.publicKey] });
      await expect(client.fetchManifest()).rejects.toThrow(ManifestSignatureError);
    });

    it("rejects a secp256k1 key against a bucket that only published Ed25519", async () => {
      const ed = generateKeyPair("ed25519");
      const k1 = generateKeyPair("secp256k1");
      await publish(source, [{ from: 1n, to: 2n, events: [event(1n)] }], undefined, undefined, [
        createSigner(ed.secretKey, "ed25519"),
      ]);
      const client = new Client({ source, publicKey: k1.publicKey });
      await expect(client.fetchManifest()).rejects.toThrow(/no secp256k1 signature is present/);
    });

    it("BACK-COMPAT: a new client verifies an old bucket that only has the bare .sig", async () => {
      const ed = generateKeyPair("ed25519");
      await publish(
        source,
        [{ from: 1n, to: 2n, events: [event(1n)] }],
        undefined,
        sign(ed.secretKey), // legacy signer -> writes index.json.sig only
      );
      expect(await source.get("index.json.sigs")).toBeNull();
      const client = new Client({ source, publicKey: ed.publicKey });
      await expect(collect(client.streamEvents(PID))).resolves.toHaveLength(1);
    });

    it("BACK-COMPAT: an envelope bucket still serves a readable bare .sig", async () => {
      // What an already-pinned consumer on the old client does: read
      // `index.json.sig` and verify it as a raw Ed25519 signature.
      const ed = generateKeyPair("ed25519");
      const k1 = generateKeyPair("secp256k1");
      await publish(source, [{ from: 1n, to: 2n, events: [event(1n)] }], undefined, undefined, [
        createSigner(ed.secretKey, "ed25519"),
        createSigner(k1.secretKey, "secp256k1"),
      ]);
      const body = (await source.get("index.json"))!;
      const legacy = new TextDecoder().decode((await source.get("index.json.sig"))!).trim();
      expect(legacy).toMatch(/^0x[0-9a-f]{128}$/);
      expect(() => verifyManifestSignature(body, legacy, ed.publicKey)).not.toThrow();
    });

    it("rejects when a publicKey is set but the manifest is unsigned", async () => {
      const { publicKey } = generateKeyPair();
      await publish(source, [{ from: 1n, to: 2n, events: [event(1n)] }]); // no signer
      const client = new Client({ source, publicKey });
      await expect(client.fetchManifest()).rejects.toThrow(ManifestSignatureError);
    });

    it("rejects a tampered manifest body", async () => {
      const { secretKey, publicKey } = generateKeyPair();
      await publish(source, [{ from: 1n, to: 2n, events: [event(1n)] }], undefined, sign(secretKey));
      // Tamper with index.json after signing; the signature no longer matches.
      const tampered = Buffer.from((await source.get("index.json"))!.toString("utf8").replace("0x1", "0x9"));
      await source.put("index.json", tampered);
      const client = new Client({ source, publicKey });
      await expect(client.fetchManifest()).rejects.toThrow(ManifestSignatureError);
    });
  });

  describe("listProtocols", () => {
    // Publish one sealed chunk under each id so the manifest advertises them.
    async function publishIds(store: Store, ids: string[]): Promise<void> {
      const archive = new ChunkArchive(store);
      const manifest = await Manifest.load(store);
      for (const id of ids) {
        const meta = await archive.seal(id, [event(1n)], { from: 1n, to: 2n });
        await manifest.appendChunk(id, meta);
      }
      await manifest.flush();
    }

    it("lists every published protocol id, sorted, when no prefix is given", async () => {
      await publishIds(source, ["tornado-cash-1-eth-1", "railgun-1-main", "tornado-cash-1-dai-100"]);
      const client = new Client({ source });
      expect(await client.listProtocols()).toEqual([
        "railgun-1-main",
        "tornado-cash-1-dai-100",
        "tornado-cash-1-eth-1",
      ]);
    });

    it("narrows to a protocol family by prefix", async () => {
      await publishIds(source, [
        "tornado-cash-1-eth-0.1",
        "tornado-cash-1-dai-100",
        "privacy-pools-1-eth",
        "railgun-1-main",
      ]);
      const client = new Client({ source });
      expect(await client.listProtocols("tornado-cash-1")).toEqual([
        "tornado-cash-1-dai-100",
        "tornado-cash-1-eth-0.1",
      ]);
    });

    it("matches an exact id but not an unrelated id sharing a character prefix", async () => {
      // "tornado-cash-10" must not be captured by the "tornado-cash-1" family.
      await publishIds(source, ["tornado-cash-1", "tornado-cash-1-eth-1", "tornado-cash-10-eth-1"]);
      const client = new Client({ source });
      expect(await client.listProtocols("tornado-cash-1")).toEqual([
        "tornado-cash-1",
        "tornado-cash-1-eth-1",
      ]);
    });

    it("returns an empty list when no id matches the prefix", async () => {
      await publishIds(source, ["railgun-1-main"]);
      const client = new Client({ source });
      expect(await client.listProtocols("tornado-cash-1")).toEqual([]);
    });
  });
});
