import type { CanonicalEvent, CanonicalRecord } from "@saga-sync/core";
import { isEntityRecord, EXTRA_LOG_FIELDS } from "@saga-sync/core";
import type { Hex } from "@saga-sync/core";
import type { Store } from "@saga-sync/core";
import type { ChunkMeta } from "@saga-sync/core";
import { Manifest } from "@saga-sync/core";
import { decodeAndVerify, fetchChunkFrom, ChunkNotFoundError } from "./fetch.js";
import type { ChunkExpectations } from "./verify.js";
import { StreamFormError, verifyStreamChunks } from "./verify.js";
import { loadManifest, selectSealedChunks, selectHotHead } from "./manifest.js";

export type ClientOptions = {
  // Where the published manifest + chunks live. Typically an HttpStore over
  // a CDN URL; a DiskStore works for local round-trip testing.
  source: Store;
  // Optional local store for verified sealed chunks. Sealed chunks are
  // immutable and content-addressed, so a cache hit is always safe; the
  // digest is re-verified on every read to guard against bitrot. Hot heads
  // bypass the cache entirely.
  cache?: Store;
  // Max concurrent chunk fetches. Most network time is RTT-bound, so a small
  // value (default 4) is plenty.
  concurrency?: number;
  // 0x-hex publisher public key, or several. When set, the manifest's detached
  // signature is verified on every fetch (missing/mismatched signature throws).
  // The algorithm is inferred from each key's length; verification passes if any
  // configured key verifies. See `LoadManifestOptions.publicKey`.
  publicKey?: string | string[];
};

export type StreamOptions = {
  fromBlock?: bigint;
  toBlock?: bigint;
  // Restrict the stream to events emitted by these contract addresses. Useful
  // for a stream that tracks more than one address (see the manifest's
  // `trackedAddresses`). Case-insensitive. This is a post-decode filter — every
  // chunk in the block range is still fetched and verified — so it trims what
  // the caller sees, not what is downloaded. Passing an address the stream does
  // not track throws (guards against silently receiving zero events).
  addresses?: Hex[];
  // Restrict the stream to these event types by `topic0` (the event-signature
  // hash, = `eventTopic`). Most streams track several event types (e.g. Tornado
  // Deposit + Withdrawal); this keeps only the requested ones. Same semantics as
  // `addresses`: case-insensitive, post-decode, and throws on a topic the stream
  // does not track (see the manifest's `trackedEventTopics`).
  eventTopics?: Hex[];
};

// Selects a stream by an on-chain contract address instead of its protocol id.
// The client resolves it against the manifest's `trackedAddresses` (and
// `chainId`, when given) to exactly one stream. See `Client.resolveProtocolId`.
export type ProtocolSelector = {
  address: Hex;
  // Optional chain guard (0x-hex quantity), compared numerically so "0x1"
  // matches "0x01". A manifest is single-chain in practice, so this mostly
  // guards against pointing the client at the wrong bucket.
  chainId?: Hex;
};

// `streamEvents` accepts either a protocol id or an address selector.
export type StreamTarget = string | ProtocolSelector;

const DEFAULT_CONCURRENCY = 4;

// Thrown when a request names something the publication doesn't have: an unknown
// stream key, an address no stream (or more than one) tracks, or a filter value
// the stream doesn't track. Distinct from the verification errors, since the
// fix is in the caller, not the publication.
export class StreamRequestError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "StreamRequestError";
  }
}

// The consumer's entry point. Holds a (source, optional cache) pair and offers
// three layers: raw manifest, single chunk, and a merged streamEvents iterator
// across sealed chunks + the hot head.
export class Client {
  private readonly source: Store;
  private readonly cache: Store | undefined;
  private readonly concurrency: number;
  private readonly publicKey: string | string[] | undefined;

  constructor(opts: ClientOptions) {
    this.source = opts.source;
    this.cache = opts.cache;
    this.concurrency = opts.concurrency ?? DEFAULT_CONCURRENCY;
    this.publicKey = opts.publicKey;
    if (!Number.isInteger(this.concurrency) || this.concurrency < 1) {
      throw new Error(`concurrency must be a positive integer; got ${opts.concurrency}`);
    }
  }

  // Layer 1: fetch and parse the manifest (verifying its signature when a public
  // key was configured).
  fetchManifest(key: string = "index.json"): Promise<Manifest> {
    return loadManifest(this.source, key, { publicKey: this.publicKey });
  }

  // Layer 2: fetch one chunk by its manifest entry. Goes through the cache
  // path (for sealed chunks) so callers get the same efficiency as
  // streamEvents. A bare ChunkMeta does not say which stream it belongs to, so
  // the record-shape check runs only when `expect` is passed (streamEvents
  // always passes it).
  fetchChunk(
    meta: ChunkMeta,
    opts: { hot?: boolean; expect?: ChunkExpectations } = {},
  ): Promise<CanonicalRecord[]> {
    return opts.hot
      ? fetchChunkFrom(this.source, meta, opts.expect)
      : this.fetchSealed(meta, opts.expect);
  }

  // Layer 1.5: discover the protocol streams a manifest publishes. Streams are
  // granular per-pool (e.g. "tornado-cash-1-eth-0.1", "tornado-cash-1-dai-100"),
  // so passing the family prefix "tornado-cash-1" returns every denomination's
  // id — the enumeration a consumer needs before it can pick or fan out over
  // streamEvents. Omit `prefix` to list everything; result is sorted.
  async listProtocols(prefix?: string): Promise<string[]> {
    const ids = (await this.fetchManifest()).protocolIds();
    return (prefix === undefined ? ids : ids.filter((id) => matchesFamily(id, prefix))).sort();
  }

  // Resolve an address selector to exactly one stream id (or throw if none / more
  // than one match). Exposed so a caller can resolve without streaming.
  async resolveProtocolId(selector: ProtocolSelector): Promise<string> {
    return resolveOne(await this.fetchManifest(), selector);
  }

  // Layer 3: merged event stream for a protocol. Yields events in block order
  // across all sealed chunks in the optional [fromBlock, toBlock) window,
  // then the hot head (re-fetched every call, never cached). `target` is either
  // a protocol id or an address selector; a selector resolves to one stream and
  // implicitly filters to that address.
  async *streamEvents(
    target: StreamTarget,
    opts: StreamOptions = {},
  ): AsyncGenerator<CanonicalRecord, void, void> {
    const manifest = await this.fetchManifest();
    let protocolId: string;
    let effectiveOpts = opts;
    if (typeof target === "string") {
      protocolId = target;
    } else {
      if (opts.addresses !== undefined) {
        throw new StreamRequestError(
          "streamEvents: pass the address via the selector, not opts.addresses",
        );
      }
      protocolId = resolveOne(manifest, target);
      effectiveOpts = { ...opts, addresses: [target.address] };
    }
    if (!manifest.protocolIds().includes(protocolId)) {
      throw new StreamRequestError(`the manifest has no stream "${protocolId}"`);
    }
    // The whole chunk list is checked, not just the chunks in the window: a gap
    // or overlap anywhere means the entry is not what a producer publishes.
    verifyStreamChunks(protocolId, manifest.sealedChunks(protocolId), manifest.hotHead(protocolId));
    const extraLogFields = manifest.extraLogFields(protocolId) ?? [];
    const unknownFields = extraLogFields.filter((f) => !EXTRA_LOG_FIELDS.includes(f));
    if (unknownFields.length > 0) {
      throw new StreamFormError(
        `stream "${protocolId}" declares unknown log field(s): ${unknownFields.join(", ")}`,
      );
    }
    const sealed = selectSealedChunks(manifest.sealedChunks(protocolId), effectiveOpts);
    const hot = selectHotHead(manifest.hotHead(protocolId), effectiveOpts);
    const keepAddress = buildSetFilter(
      protocolId,
      effectiveOpts.addresses,
      manifest.trackedAddresses(protocolId),
      "address(es)",
      (e) => e.contractAddress,
    );
    const keepTopic = buildSetFilter(
      protocolId,
      effectiveOpts.eventTopics,
      manifest.trackedEventTopics(protocolId),
      "event topic(s)",
      (e) => e.eventTopic,
    );
    const keep = (e: CanonicalRecord): boolean => keepAddress(e) && keepTopic(e);
    const expect: ChunkExpectations = { extraLogFields };

    for await (const events of this.fetchSealedOrdered(sealed, expect)) {
      for (const event of events) if (keep(event)) yield event;
    }

    // Post-crash overlap: the producer sealed a chunk but died before clearing
    // the hot head, so the hot head re-serves blocks the sealed chain already
    // covers. Sealed is authoritative there; emitting both would duplicate
    // those records. A hot head wholly inside sealed coverage is not fetched.
    const allSealed = manifest.sealedChunks(protocolId);
    const sealedTo =
      allSealed.length > 0 ? BigInt(allSealed[allSealed.length - 1]!.toBlock) : null;
    if (hot && (sealedTo === null || BigInt(hot.toBlock) > sealedTo)) {
      const events = await fetchChunkFrom(this.source, hot, expect);
      for (const event of events) {
        if (sealedTo !== null && BigInt(event.blockNumber) < sealedTo) continue;
        if (keep(event)) yield event;
      }
    }
  }

  // Cache-aware sealed fetch: check cache → on miss, fetch from source, verify,
  // populate cache. Verification runs on both paths so every byte the
  // application sees was just verified.
  private async fetchSealed(
    meta: ChunkMeta,
    expect?: ChunkExpectations,
  ): Promise<CanonicalRecord[]> {
    if (this.cache) {
      const cached = await this.cache.get(meta.file);
      if (cached) return await decodeAndVerify(cached, meta, expect);
    }
    const compressed = await this.source.get(meta.file);
    if (!compressed) throw new ChunkNotFoundError(meta);
    const events = await decodeAndVerify(compressed, meta, expect);
    if (this.cache) await this.cache.put(meta.file, compressed);
    return events;
  }

  // Sliding window — keep up to `concurrency` sealed-chunk fetches in flight;
  // yield them strictly in submission order so consumers see events in
  // block-range order regardless of which fetch finished first. Per-chunk
  // peak memory is one decompressed chunk (~10 MiB); across chunks it is
  // bounded by `concurrency`.
  private async *fetchSealedOrdered(
    metas: ChunkMeta[],
    expect: ChunkExpectations,
  ): AsyncGenerator<CanonicalRecord[], void, void> {
    const queue: Promise<CanonicalRecord[]>[] = [];
    let next = 0;
    while (next < metas.length && queue.length < this.concurrency) {
      queue.push(this.fetchSealed(metas[next++]!, expect));
    }
    while (queue.length > 0) {
      const events = await queue.shift()!;
      if (next < metas.length) queue.push(this.fetchSealed(metas[next++]!, expect));
      yield events;
    }
  }
}

// A protocol id belongs to a family if it equals the prefix or extends it by a
// "-" segment, so "tornado-cash-1" matches "tornado-cash-1-eth-0.1" but not an
// unrelated id that merely starts with the same characters.
function matchesFamily(id: string, prefix: string): boolean {
  return id === prefix || id.startsWith(`${prefix}-`);
}

// Resolve an address selector against a manifest to exactly one protocol id.
// Matches on `trackedAddresses` (case-insensitive) and, when given, `chainId`
// (compared numerically). Throws on zero or multiple matches — a selector must
// name one stream.
function resolveOne(manifest: Manifest, selector: ProtocolSelector): string {
  const addr = selector.address.toLowerCase();
  const matches = manifest.protocolIds().filter((id) => {
    const addrs = manifest.trackedAddresses(id);
    if (!addrs?.some((a) => a.toLowerCase() === addr)) return false;
    if (selector.chainId === undefined) return true;
    const cid = manifest.chainId(id);
    return cid !== undefined && sameQuantity(cid, selector.chainId);
  });
  const on = selector.chainId ? ` on chain ${selector.chainId}` : "";
  if (matches.length === 0) {
    throw new StreamRequestError(
      `streamEvents: no stream tracks address ${selector.address}${on} in this manifest`,
    );
  }
  if (matches.length > 1) {
    throw new StreamRequestError(
      `streamEvents: address ${selector.address}${on} matches multiple streams ` +
        `(${matches.join(", ")}); pass a protocol id to disambiguate`,
    );
  }
  return matches[0]!;
}

// Compare two 0x-hex quantities numerically ("0x1" == "0x01"), falling back to
// a case-insensitive string match if either is not a valid quantity.
function sameQuantity(a: Hex, b: Hex): boolean {
  try {
    return BigInt(a) === BigInt(b);
  } catch {
    return a.toLowerCase() === b.toLowerCase();
  }
}

// Build a per-event predicate for streamEvents' `addresses`/`eventTopics`
// filters. No `requested` → keep everything. Otherwise match (case-insensitively)
// on the field `pick` returns, after asserting every requested value is one the
// stream actually tracks — a typo'd or wrong-stream value fails loudly instead
// of silently yielding nothing. `tracked` is the manifest's advertised set (may
// be undefined on a pre-metadata manifest, in which case the guard is skipped).
function buildSetFilter(
  protocolId: string,
  requested: Hex[] | undefined,
  tracked: Hex[] | undefined,
  label: string,
  pick: (event: CanonicalEvent) => Hex,
): (event: CanonicalRecord) => boolean {
  if (requested === undefined) return () => true;
  const want = new Set(requested.map((v) => v.toLowerCase()));
  if (tracked) {
    const trackedSet = new Set(tracked.map((v) => v.toLowerCase()));
    const unknown = [...want].filter((v) => !trackedSet.has(v));
    if (unknown.length > 0) {
      throw new StreamRequestError(
        `stream "${protocolId}" does not track ${label}: ${unknown.join(", ")}. ` +
          `Tracked: ${tracked.join(", ")}`,
      );
    }
  }
  // Entity records have no contract address or topic; a filter on either simply
  // cannot match one. Excluding them is the honest answer — the alternative is
  // throwing on a field they never had.
  return (event) => !isEntityRecord(event) && want.has(pick(event).toLowerCase());
}
