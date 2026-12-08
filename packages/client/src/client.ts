import type { CanonicalEntity, CanonicalEvent, CanonicalRecord } from "@saga-sync/core";
import { isEntityRecord } from "@saga-sync/core";
import type { Hex, ExtraLogField } from "@saga-sync/core";
import type { Store } from "@saga-sync/core";
import type { ChunkMeta } from "@saga-sync/core";
import { Manifest } from "@saga-sync/core";
import { decodeAndVerify, fetchChunkFrom, ChunkNotFoundError } from "./fetch.js";
import type { ChunkExpectations } from "./verify.js";
import { loadManifest, selectSealedChunks, selectHotHead } from "./manifest.js";
import { SnapshotCache } from "./snapshot-cache.js";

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
  // Cache the fetched (and verified) manifest in memory for this many
  // milliseconds, so a consumer's coverage + stream round — resolveProtocolId,
  // coverage, streamEvents — shares ONE snapshot and pays one index.json fetch
  // instead of one per call (per manifest key). Concurrent calls coalesce into
  // a single in-flight fetch; a failed fetch is never cached. Default 0: every
  // fetchManifest goes to the source. Hot heads are unaffected: streamEvents
  // always re-reads the chunk files for a hot head it selected from the
  // snapshot.
  manifestTtlMs?: number;
};

export type StreamOptions = {
  // Block window, half-open like the chunk ranges: records are yielded with
  // fromBlock <= blockNumber < toBlock. Enforced per record at emit — chunk
  // selection is coarse (chunks merely overlapping are fetched), so records of
  // a straddling chunk outside the window are dropped here.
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
  // Assert the stream's record kind (SPEC §3.4: a stream carries one kind).
  // 'log' types the stream as CanonicalEvent, 'entity' as CanonicalEntity; the
  // first record of the other kind in any fetched chunk — in-window or not —
  // throws RecordKindError rather than being skipped, so pointing a consumer at
  // the wrong stream fails loudly instead of yielding an empty history. The
  // manifest does not declare a stream's kind, so this surfaces on the first
  // chunk, not up front. Omit to accept either kind (CanonicalRecord).
  kind?: RecordKind;
  // Optional log fields the caller needs on every record, e.g.
  // ["transactionHash"]. Checked against the stream's declared
  // `extraLogFields` before any chunk is fetched: an undeclared one throws
  // MissingLogFieldsError (typically the wrong publication — the root instead
  // of /v2). A declared field is already enforced on every record by chunk
  // verification, so this up-front check is the whole guarantee. Together with
  // kind 'log' the yielded type marks the fields as present; without it the
  // runtime check still applies. Cannot be combined with kind 'entity'.
  requireLogFields?: readonly ExtraLogField[];
};

// A log carrying the required extra fields `F` (see StreamOptions.requireLogFields).
export type LogWith<F extends ExtraLogField> = CanonicalEvent & Required<Pick<CanonicalEvent, F>>;

// The two record kinds of SPEC §3.4.
export type RecordKind = "log" | "entity";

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

// One stream's covered range from a single manifest snapshot; see
// `Client.coverage`. `lastCoveredBlock` is the exclusive coverage end.
export type StreamCoverage = {
  protocolId: string;
  firstCoveredBlock: bigint | null;
  lastCoveredBlock: bigint | null;
};

const DEFAULT_CONCURRENCY = 4;

// The consumer's entry point. Holds a (source, optional cache) pair and offers
// three layers: raw manifest, single chunk, and a merged streamEvents iterator
// across sealed chunks + the hot head.
export class Client {
  private readonly source: Store;
  private readonly cache: Store | undefined;
  private readonly concurrency: number;
  private readonly publicKey: string | string[] | undefined;
  private readonly manifestCache: SnapshotCache<Manifest>;

  constructor(opts: ClientOptions) {
    this.source = opts.source;
    this.cache = opts.cache;
    this.concurrency = opts.concurrency ?? DEFAULT_CONCURRENCY;
    this.publicKey = opts.publicKey;
    if (!Number.isInteger(this.concurrency) || this.concurrency < 1) {
      throw new Error(`concurrency must be a positive integer; got ${opts.concurrency}`);
    }
    // SnapshotCache validates ttlMs; a bad manifestTtlMs throws here.
    this.manifestCache = new SnapshotCache(opts.manifestTtlMs ?? 0);
  }

  // Layer 1: Fetch and parse the manifest (verifying the signature when a public
  // key was configured). Snapshots are cached per key for `manifestTtlMs`.
  fetchManifest(key: string = "index.json"): Promise<Manifest> {
    return this.manifestCache.get(key, () =>
      loadManifest(this.source, key, { publicKey: this.publicKey }),
    );
  }

  // Bypass the snapshot cache: fetch the manifest from the source and make it
  // the cached snapshot. Used when the cached one proved outdated.
  private refreshManifest(key: string = "index.json"): Promise<Manifest> {
    return this.manifestCache.refresh(key, () =>
      loadManifest(this.source, key, { publicKey: this.publicKey }),
    );
  }

  // Coverage of one stream from ONE manifest snapshot: resolves a selector (if
  // given) and reports the covered range. `firstCoveredBlock` is inclusive,
  // `lastCoveredBlock` is the EXCLUSIVE end (SPEC §5) — data exists up to it
  // minus one; a chain scan resumes AT it. Both null when the stream has no
  // chunks yet (or the id is unknown). Throws NotPublishedError /
  // AmbiguousStreamError for selectors, like resolveProtocolId.
  async coverage(target: StreamTarget): Promise<StreamCoverage> {
    const manifest = await this.fetchManifest();
    const protocolId = typeof target === "string" ? target : resolveOne(manifest, target);
    return {
      protocolId,
      firstCoveredBlock: manifest.firstCoveredBlock(protocolId),
      lastCoveredBlock: manifest.lastCoveredBlock(protocolId),
    };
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

  // Resolve an address selector to exactly one stream id. Exposed so a caller
  // can resolve without streaming. Throws NotPublishedError when no stream
  // tracks the address (the "fall back to the chain" signal) and
  // AmbiguousStreamError when more than one does; all other throws are fetch
  // or verification failures.
  async resolveProtocolId(selector: ProtocolSelector): Promise<string> {
    return resolveOne(await this.fetchManifest(), selector);
  }

  // Layer 3: merged event stream for a protocol. Yields events in block order
  // across all sealed chunks in the optional half-open [fromBlock, toBlock)
  // window, then the hot head (re-fetched every call, never cached). The window
  // is enforced per event: a chunk straddling a bound is fetched whole but only
  // its in-window events are emitted. `target` is either a protocol id or an
  // address selector; a selector resolves to one stream and implicitly filters
  // to that address. Throws StreamGapError when the published chain has a hole
  // (interior or sealed→hot seam) inside the window — a consumer must fill it
  // from the chain or fail, never silently miss those events.
  //
  // `opts.kind` narrows the yielded type and asserts the stream's record kind;
  // see StreamOptions.kind.
  //
  // A hot head that is gone (ChunkNotFoundError) means the snapshot is
  // outdated: the producer replaced that file since. The stream then re-fetches
  // the manifest once, bypassing manifestTtlMs, and resumes from it where the
  // sealed chunks left off, never past the outdated snapshot's coverage — so it
  // stays consistent with a coverage() answer from that snapshot. If the fresh
  // manifest cannot finish the stream (the CDN still serves the old one, or it
  // covers less), the original ChunkNotFoundError is thrown.
  streamEvents<F extends ExtraLogField>(
    target: StreamTarget,
    opts: StreamOptions & { kind: "log"; requireLogFields: readonly F[] },
  ): AsyncGenerator<LogWith<F>, void, void>;
  streamEvents(
    target: StreamTarget,
    opts: StreamOptions & { kind: "log" },
  ): AsyncGenerator<CanonicalEvent, void, void>;
  streamEvents(
    target: StreamTarget,
    opts: StreamOptions & { kind: "entity" },
  ): AsyncGenerator<CanonicalEntity, void, void>;
  streamEvents(
    target: StreamTarget,
    opts?: StreamOptions,
  ): AsyncGenerator<CanonicalRecord, void, void>;
  async *streamEvents(
    target: StreamTarget,
    opts: StreamOptions = {},
  ): AsyncGenerator<CanonicalRecord, void, void> {
    // Address and topic are log fields: with them, an entity stream could only
    // ever yield nothing, so asking for both is a contradiction, not a filter.
    if (
      opts.kind === "entity" &&
      (typeof target !== "string" ||
        opts.addresses !== undefined ||
        opts.eventTopics !== undefined ||
        opts.requireLogFields !== undefined)
    ) {
      throw new Error(
        "streamEvents: kind 'entity' cannot be combined with an address selector, " +
          "addresses, eventTopics or requireLogFields (those are log fields)",
      );
    }
    const manifest = await this.fetchManifest();
    let protocolId: string;
    let effectiveOpts = opts;
    if (typeof target === "string") {
      protocolId = target;
    } else {
      if (opts.addresses !== undefined) {
        throw new Error(
          "streamEvents: pass the address via the selector, not opts.addresses",
        );
      }
      protocolId = resolveOne(manifest, target);
      effectiveOpts = { ...opts, addresses: [target.address] };
    }

    // A required log field the stream does not declare can never appear: the
    // chunk check enforces exactly the declared set. Fail before any fetch.
    const declared = manifest.extraLogFields(protocolId) ?? [];
    const missing = (opts.requireLogFields ?? []).filter((f) => !declared.includes(f));
    if (missing.length > 0) throw new MissingLogFieldsError(protocolId, missing, declared);
    yield* this.streamSnapshot(manifest, protocolId, effectiveOpts, true);
  }

  // streamEvents over one manifest snapshot, after resolution and option checks.
  // `mayRefresh`: whether a missing hot head may trigger one manifest refresh.
  private async *streamSnapshot(
    manifest: Manifest,
    protocolId: string,
    effectiveOpts: StreamOptions,
    mayRefresh: boolean,
  ): AsyncGenerator<CanonicalRecord, void, void> {
    const declared = manifest.extraLogFields(protocolId) ?? [];
    // Refuse to stream a window that straddles a hole (interior or sealed→hot
    // seam): silently skipping the range would drop its events (SPEC §3.5).
    const { fromBlock, toBlock } = effectiveOpts;
    const straddling = uncoveredGaps(manifest, protocolId).filter(
      (g) =>
        (toBlock === undefined || g.from < toBlock) &&
        (fromBlock === undefined || g.to > fromBlock),
    );
    if (straddling.length > 0) throw new StreamGapError(protocolId, straddling);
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
    // Enforce the window per record: chunk selection is by overlap, so a chunk
    // straddling fromBlock/toBlock also holds records outside the window.
    const keep = (e: CanonicalRecord): boolean => {
      const b = BigInt(e.blockNumber);
      return (
        (fromBlock === undefined || b >= fromBlock) &&
        (toBlock === undefined || b < toBlock) &&
        keepAddress(e) &&
        keepTopic(e)
      );
    };
    // Checked on every fetched record, before the window, sealed/hot overlap
    // and filters, which would otherwise hide a wrong-kind record.
    const { kind } = effectiveOpts;
    const checkKind = (e: CanonicalRecord): void => {
      if (kind === undefined) return;
      const entity = isEntityRecord(e);
      if (entity !== (kind === "entity")) {
        throw new RecordKindError(protocolId, kind, entity ? e.entity : "log");
      }
    };
    const expect: ChunkExpectations = { extraLogFields: declared };

    for await (const events of this.fetchSealedOrdered(sealed, expect)) {
      for (const event of events) {
        checkKind(event);
        if (keep(event)) yield event;
      }
    }

    // Post-crash overlap: the producer sealed a chunk but died before clearing
    // the hot head, so the hot head re-serves blocks the sealed chain already
    // covers. Sealed is authoritative there; emitting both would duplicate
    // those records. So the hot head is only fetched when both it and the
    // window reach past the sealed chain's (exclusive) end.
    const sealedChain = manifest.sealedChunks(protocolId);
    const sealedEnd =
      sealedChain.length > 0 ? BigInt(sealedChain[sealedChain.length - 1]!.toBlock) : null;
    const coveredBySealed = (block: bigint): boolean => sealedEnd !== null && block < sealedEnd;
    const hotReachesPastSealed = hot !== undefined && !coveredBySealed(BigInt(hot.toBlock) - 1n);
    const windowReachesPastSealed = toBlock === undefined || !coveredBySealed(toBlock - 1n);
    if (!hotReachesPastSealed || !windowReachesPastSealed) return;

    let hotRecords: CanonicalRecord[];
    try {
      hotRecords = await fetchChunkFrom(this.source, hot, expect);
    } catch (err) {
      const hotHeadGone = err instanceof ChunkNotFoundError;
      if (!hotHeadGone || !mayRefresh) throw err;
      yield* this.resumeFromFreshManifest(manifest, protocolId, effectiveOpts, sealedEnd, err);
      return;
    }
    for (const record of hotRecords) {
      checkKind(record);
      if (coveredBySealed(BigInt(record.blockNumber))) continue;
      if (keep(record)) yield record;
    }
  }

  // The hot head of `stale` is gone. Everything in the window below
  // `staleSealedEnd` (the exclusive end of stale's sealed chain) has been
  // emitted; continue from there with a freshly fetched manifest, capped at
  // stale's coverage end so the stream never outruns the snapshot the caller
  // sized it by.
  private async *resumeFromFreshManifest(
    stale: Manifest,
    protocolId: string,
    opts: StreamOptions,
    staleSealedEnd: bigint | null,
    hotHeadMissing: ChunkNotFoundError,
  ): AsyncGenerator<CanonicalRecord, void, void> {
    const fresh = await this.refreshManifest();
    const resumeTo = opts.toBlock ?? stale.lastCoveredBlock(protocolId);
    const freshCoverageEnd = fresh.lastCoveredBlock(protocolId);
    const freshCoversWindow =
      resumeTo !== null && freshCoverageEnd !== null && freshCoverageEnd >= resumeTo;
    // The same manifest again (the CDN still serves it) names the same missing file.
    const freshReplacedHotHead =
      fresh.hotHead(protocolId)?.file !== stale.hotHead(protocolId)?.file;
    if (!freshCoversWindow || !freshReplacedHotHead) throw hotHeadMissing;

    const alreadyEmittedTo =
      staleSealedEnd !== null && (opts.fromBlock === undefined || staleSealedEnd > opts.fromBlock)
        ? staleSealedEnd
        : opts.fromBlock;
    yield* this.streamSnapshot(
      fresh,
      protocolId,
      { ...opts, fromBlock: alreadyEmittedTo, toBlock: resumeTo },
      false,
    );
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

// Thrown when an address selector matches no stream in the manifest: the
// publisher simply does not serve this address. This is the ONLY resolution
// failure that means "fall back to the chain". Network failures, digest
// mismatches, and signature errors throw their own types instead — a consumer
// catching this must not swallow those (SPEC §3.5: "not published" is neither
// "did not happen" nor "failed to verify").
export class NotPublishedError extends Error {
  readonly selector: ProtocolSelector;
  constructor(selector: ProtocolSelector, on: string) {
    super(`no stream tracks address ${selector.address}${on} in this manifest`);
    this.name = "NotPublishedError";
    this.selector = selector;
  }
}

// Thrown when an address selector matches more than one stream. The data is
// published — the selector is underspecified — so treating this as
// "not published" (e.g. silently switching to RPC) would hide a misconfiguration.
export class AmbiguousStreamError extends Error {
  readonly selector: ProtocolSelector;
  readonly matches: string[];
  constructor(selector: ProtocolSelector, on: string, matches: string[]) {
    super(
      `address ${selector.address}${on} matches multiple streams ` +
        `(${matches.join(", ")}); pass a protocol id to disambiguate`,
    );
    this.name = "AmbiguousStreamError";
    this.selector = selector;
    this.matches = matches;
  }
}

// All holes in a stream's publication: interior holes reported by
// manifest.gaps(), plus — when a hot head sits behind sealed chunks — a
// non-adjacent sealed→hot seam [sealedTo, hotFrom), which breaks the
// partition invariant of SPEC §5 just as much as an interior hole. An overlap
// at the seam (hotFrom < sealedTo) is NOT a gap: the post-crash hot head
// legitimately re-serves sealed blocks.
function uncoveredGaps(
  manifest: Manifest,
  protocolId: string,
): { from: bigint; to: bigint }[] {
  const holes = manifest
    .gaps(protocolId)
    .map((g) => ({ from: BigInt(g.from), to: BigInt(g.to) }));
  const sealed = manifest.sealedChunks(protocolId);
  const hot = manifest.hotHead(protocolId);
  if (sealed.length > 0 && hot !== undefined) {
    const sealedTo = BigInt(sealed[sealed.length - 1]!.toBlock);
    const hotFrom = BigInt(hot.fromBlock);
    if (hotFrom > sealedTo) holes.push({ from: sealedTo, to: hotFrom });
  }
  return holes;
}

// Thrown by streamEvents when the publication has a hole inside the requested
// window. Streaming past it would silently drop the events in the hole — the
// worst failure a state-sync source can have (SPEC §3.5: the consumer would
// read "not published" as "did not happen"). The consumer decides: fill the
// listed ranges from the chain, or fail — never a truncated stream by default.
// Carries every gap (half-open block ranges) the window intersects.
export class StreamGapError extends Error {
  readonly protocolId: string;
  readonly gaps: { from: bigint; to: bigint }[];
  constructor(protocolId: string, gaps: { from: bigint; to: bigint }[]) {
    super(
      `stream "${protocolId}" has ${gaps.length} gap(s) within the requested window: ` +
        gaps.map((g) => `[0x${g.from.toString(16)},0x${g.to.toString(16)})`).join(", ") +
        `; refusing to stream across a hole`,
    );
    this.name = "StreamGapError";
    this.protocolId = protocolId;
    this.gaps = gaps;
  }
}

// Thrown by streamEvents with `kind` set when a fetched record is of the other
// kind: the target is not the stream the caller thinks it is. `found` is the
// entity kind name (e.g. "railgun-operation") or "log".
export class RecordKindError extends Error {
  readonly protocolId: string;
  readonly expected: RecordKind;
  readonly found: string;
  constructor(protocolId: string, expected: RecordKind, found: string) {
    super(
      `stream "${protocolId}" carries ${found === "log" ? "log" : `entity ("${found}")`} ` +
        `records, but kind '${expected}' was requested`,
    );
    this.name = "RecordKindError";
    this.protocolId = protocolId;
    this.expected = expected;
    this.found = found;
  }
}

// Thrown by streamEvents when `requireLogFields` names a field the stream does
// not declare in its manifest `extraLogFields`, so no record can carry it.
// Usually a configuration error (e.g. the root publication instead of /v2):
// falling back to the chain would hide it, so a consumer should fail.
export class MissingLogFieldsError extends Error {
  readonly protocolId: string;
  readonly missing: ExtraLogField[];
  readonly declared: ExtraLogField[];
  constructor(protocolId: string, missing: ExtraLogField[], declared: ExtraLogField[]) {
    super(
      `stream "${protocolId}" does not publish required log field(s) ${missing.join(", ")}; ` +
        `declared extraLogFields: [${declared.join(", ")}]`,
    );
    this.name = "MissingLogFieldsError";
    this.protocolId = protocolId;
    this.missing = missing;
    this.declared = declared;
  }
}

// Resolve an address selector against a manifest to exactly one protocol id.
// Matches on `trackedAddresses` (case-insensitive) and, when given, `chainId`
// (compared numerically). Throws NotPublishedError on zero matches and
// AmbiguousStreamError on multiple — a selector must name one stream.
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
  if (matches.length === 0) throw new NotPublishedError(selector, on);
  if (matches.length > 1) throw new AmbiguousStreamError(selector, on, matches);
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
      throw new Error(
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
