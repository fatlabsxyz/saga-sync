import { sha256Hex } from "@saga-sync/core";
import type { ChunkMeta } from "@saga-sync/core";
import type { CanonicalRecord } from "@saga-sync/core";
import { isEntityRecord, BASE_LOG_FIELDS } from "@saga-sync/core";
import type { ExtraLogField } from "@saga-sync/core";

// Thrown when a chunk's recomputed digest does not match the manifest. Carries
// both digests so the caller can log them; both are lower-case 0x-prefixed.
export class DigestMismatchError extends Error {
  readonly meta: ChunkMeta;
  readonly expected: string;
  readonly actual: string;
  constructor(meta: ChunkMeta, expected: string, actual: string) {
    super(
      `digest mismatch for ${meta.file}: expected ${expected}, got ${actual}`,
    );
    this.name = "DigestMismatchError";
    this.meta = meta;
    this.expected = expected;
    this.actual = actual;
  }
}

// Recompute the sha256 of the chunk's uncompressed JSONL bytes and compare to
// the manifest entry. Mandatory on every fetched chunk (cache hits included) —
// the whole point of the system is verifiable distribution.
export function verifyDigest(meta: ChunkMeta, uncompressed: Uint8Array): void {
  if (meta.digest.type !== "sha256") {
    throw new Error(`unsupported digest type ${meta.digest.type} for ${meta.file}`);
  }
  const expected = normalize(meta.digest.data);
  const actual = sha256Hex(uncompressed);
  if (expected !== actual) {
    throw new DigestMismatchError(meta, expected, actual);
  }
}

function normalize(hex: string): string {
  const s = hex.toLowerCase();
  return s.startsWith("0x") ? s : `0x${s}`;
}

// Thrown when a chunk's events violate the canonical form (SPEC §3.3) the digest
// cannot catch on its own: out-of-range blocks, or a non-ascending order. The
// digest proves the bytes match the manifest; this proves the manifest author
// honored the ordering + range contract (defense against a buggy, even if
// trusted, producer).
export class CanonicalFormError extends Error {
  readonly meta: ChunkMeta;
  constructor(meta: ChunkMeta, detail: string) {
    super(`chunk ${meta.file} violates canonical form: ${detail}`);
    this.name = "CanonicalFormError";
    this.meta = meta;
  }
}

// Thrown when a manifest or a stream's entry is malformed: its chunks are not
// contiguous, a chunk's range or digest is invalid, or the manifest declares
// something this client cannot read. Raised before any chunk is fetched.
export class StreamFormError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "StreamFormError";
  }
}

const ADDRESS = /^0x[0-9a-f]{40}$/;
const WORD = /^0x[0-9a-f]{64}$/;
const DATA = /^0x(?:[0-9a-f]{2})*$/;
// A quantity as SPEC §3.3 writes it: lower-case, minimal 0x-hex, no leading zeros.
const QUANTITY = /^0x(?:0|[1-9a-f][0-9a-f]*)$/;

// Check a stream's chunk list before reading it (SPEC §3.1): each chunk has a
// valid range and sha256 digest, and the sealed chunks and the hot head follow
// one another with no gap or overlap. Without this, an overlapping hot head
// would yield its events twice.
export function verifyStreamChunks(
  protocolId: string,
  sealed: ChunkMeta[],
  hot: ChunkMeta | undefined,
): void {
  const invalid = (detail: string) => new StreamFormError(`stream "${protocolId}": ${detail}`);
  const all = hot ? [...sealed, hot] : sealed;
  let previous: ChunkMeta | undefined;
  for (const chunk of all) {
    if (!QUANTITY.test(chunk.fromBlock) || !QUANTITY.test(chunk.toBlock)) {
      throw invalid(`${chunk.file} has a non-canonical range [${chunk.fromBlock}, ${chunk.toBlock})`);
    }
    if (BigInt(chunk.fromBlock) > BigInt(chunk.toBlock)) {
      throw invalid(`${chunk.file} ends before it starts`);
    }
    if (typeof chunk.file !== "string" || chunk.file.length === 0) {
      throw invalid(`a chunk has no file name`);
    }
    if (chunk.digest?.type !== "sha256" || !WORD.test(chunk.digest.data)) {
      throw invalid(`${chunk.file} has an unsupported or malformed digest`);
    }
    // A hot head may start inside the sealed chunks: one left over from a crash
    // between sealing and clearing it re-serves sealed blocks, and streamEvents
    // drops its records for them. It must still not leave a gap.
    const seamOk =
      chunk === hot && previous ? BigInt(chunk.fromBlock) <= BigInt(previous.toBlock) : false;
    if (previous && chunk.fromBlock !== previous.toBlock && !seamOk) {
      throw invalid(
        `${chunk.file} starts at ${chunk.fromBlock}, but the previous chunk ends at ${previous.toBlock}`,
      );
    }
    previous = chunk;
  }
}

// Parse a chunk's uncompressed JSONL, requiring the exact bytes SPEC §3.3 pins:
// one compact JSON object per line, every line (the last included) ending in
// "\n", lowercase hex, minimal quantities, and eventTopic = topics[0]. Comparing
// each line to the re-serialized record also rules out whitespace, reordered or
// duplicate keys. Field SET and order against the stream's declaration, and
// ordering across records, are checked by verifyChunkEvents.
export function parseCanonicalLines(meta: ChunkMeta, text: string): CanonicalRecord[] {
  if (text.length === 0) return [];
  if (!text.endsWith("\n")) {
    throw new CanonicalFormError(meta, "the last line does not end with a newline");
  }
  return text
    .slice(0, -1)
    .split("\n")
    .map((line, i) => {
      const at = `line ${i + 1}`;
      if (line.length === 0) throw new CanonicalFormError(meta, `${at} is empty`);
      let record: CanonicalRecord;
      try {
        record = JSON.parse(line) as CanonicalRecord;
      } catch (err) {
        throw new CanonicalFormError(meta, `${at} is not JSON: ${(err as Error).message}`);
      }
      if (typeof record !== "object" || record === null || Array.isArray(record)) {
        throw new CanonicalFormError(meta, `${at} is not a JSON object`);
      }
      const problem = isEntityRecord(record) ? entityProblem(record) : logProblem(record);
      if (problem) throw new CanonicalFormError(meta, `${at}: ${problem}`);
      if (JSON.stringify(record) !== line) {
        throw new CanonicalFormError(meta, `${at} is not in canonical JSON form`);
      }
      return record;
    });
}

function logProblem(record: CanonicalRecord): string | null {
  const log = record as Partial<Record<string, unknown>>;
  if (typeof log.contractAddress !== "string" || !ADDRESS.test(log.contractAddress)) {
    return "contractAddress is not a lowercase 20-byte hex value";
  }
  if (typeof log.eventTopic !== "string" || !WORD.test(log.eventTopic)) {
    return "eventTopic is not a lowercase 32-byte hex value";
  }
  const topics = log.topics;
  if (!Array.isArray(topics) || !topics.every((t) => typeof t === "string" && WORD.test(t))) {
    return "topics is not a list of lowercase 32-byte hex values";
  }
  if (topics[0] !== log.eventTopic) return "eventTopic is not the first topic";
  if (typeof log.data !== "string" || !DATA.test(log.data)) return "data is not lowercase hex bytes";
  if (typeof log.blockNumber !== "string" || !QUANTITY.test(log.blockNumber)) {
    return "blockNumber is not a minimal hex quantity";
  }
  if (typeof log.logIndex !== "string" || !QUANTITY.test(log.logIndex)) {
    return "logIndex is not a minimal hex quantity";
  }
  return null;
}

const ENTITY_FIELDS = ["entity", "blockNumber", "transactionIndex", "opIndex"];

// Entity payloads are opaque to the spec; only the four fields every record
// starts with are checked: present, first, in this order (SPEC §3.4), and the
// ordering triple in minimal hex. A payload field that repeats one of them is
// caught by the round-trip comparison, since JSON.parse keeps only the last.
function entityProblem(record: CanonicalRecord): string | null {
  const keys = Object.keys(record).slice(0, ENTITY_FIELDS.length);
  if (keys.join(",") !== ENTITY_FIELDS.join(",")) {
    return `does not start with ${ENTITY_FIELDS.join(", ")}`;
  }
  for (const field of ["blockNumber", "transactionIndex", "opIndex"] as const) {
    const value = (record as Record<string, unknown>)[field];
    if (typeof value !== "string" || !QUANTITY.test(value)) {
      return `${field} is not a minimal hex quantity`;
    }
  }
  return null;
}

// A record's position in the total order. Logs sort by (blockNumber, logIndex);
// indexer-derived entities by (blockNumber, transactionIndex, opIndex) — both are
// chain coordinates, so the two schemes are the same idea at different
// granularity. Returned as an array so one comparison covers both.
function sortKey(record: CanonicalRecord): bigint[] {
  return isEntityRecord(record)
    ? [BigInt(record.blockNumber), BigInt(record.transactionIndex), BigInt(record.opIndex)]
    : [BigInt(record.blockNumber), BigInt(record.logIndex)];
}

// Lexicographic compare of two equal-length keys. -1 / 0 / 1.
function compareKeys(a: bigint[], b: bigint[]): number {
  for (let i = 0; i < a.length; i++) {
    if (a[i]! < b[i]!) return -1;
    if (a[i]! > b[i]!) return 1;
  }
  return 0;
}

function describe(record: CanonicalRecord): string {
  return isEntityRecord(record)
    ? `(block ${record.blockNumber}, tx ${record.transactionIndex}, op ${record.opIndex})`
    : `(block ${record.blockNumber}, logIndex ${(record as { logIndex: string }).logIndex})`;
}

// What the stream's manifest entry says its records look like. Passed by the
// Client for every chunk; omitted by a caller that has no manifest entry at
// hand, in which case the per-log field-set check (4) is skipped.
export type ChunkExpectations = {
  // The stream's declared optional log fields; absent or empty means none.
  extraLogFields?: readonly ExtraLogField[];
};

const TX_HASH = /^0x[0-9a-f]{64}$/;

// The quantities a record is ordered by. A position inside a block (log index,
// transaction index, op index) is also kept within Number.MAX_SAFE_INTEGER, so a
// consumer can take it as a JS number without rounding.
function quantities(record: CanonicalRecord): [string, unknown, boolean][] {
  return isEntityRecord(record)
    ? [
        ["blockNumber", record.blockNumber, false],
        ["transactionIndex", record.transactionIndex, true],
        ["opIndex", record.opIndex, true],
      ]
    : [
        ["blockNumber", record.blockNumber, false],
        ["logIndex", (record as { logIndex?: unknown }).logIndex, true],
      ];
}

function malformedQuantity(record: CanonicalRecord): string | null {
  for (const [name, value, inBlock] of quantities(record)) {
    if (typeof value !== "string" || !QUANTITY.test(value)) {
      return `${name} ${JSON.stringify(value)} is not a minimal lower-case 0x-hex quantity`;
    }
    if (inBlock && BigInt(value) > BigInt(Number.MAX_SAFE_INTEGER)) {
      return `${name} ${value} is past Number.MAX_SAFE_INTEGER`;
    }
  }
  return null;
}

// Validate the §3.3 properties the digest does not *semantically* enforce:
//   1. every record's blockNumber is within the chunk's [fromBlock, toBlock) range
//   2. records are strictly ascending by their sort key
//   3. a chunk holds one KIND of record — logs or entities, never a mix
//   4. (with `expect`) every log has exactly the base fields plus the stream's
//      declared extras, in serialization order
//   5. every ordering quantity is a minimal lower-case 0x-hex string, and the
//      in-block ones fit a JS number
// Empty chunks pass trivially. Mandatory on every chunk, like the digest.
//
// (3) matters because the two kinds carry different provenance: a log is
// verifiable against an archive node, an entity is someone's derivation. Letting
// them interleave in one stream would let a derived record hide among records
// that can be independently checked.
export function verifyChunkEvents(
  meta: ChunkMeta,
  events: CanonicalRecord[],
  expect?: ChunkExpectations,
): void {
  const fields = expect ? [...BASE_LOG_FIELDS, ...(expect.extraLogFields ?? [])].join(",") : null;
  const from = BigInt(meta.fromBlock);
  const to = BigInt(meta.toBlock);
  let prevKey: bigint[] | null = null;
  let kind: "log" | "entity" | null = null;

  for (const record of events) {
    const thisKind = isEntityRecord(record) ? "entity" : "log";
    if (kind === null) {
      kind = thisKind;
    } else if (kind !== thisKind) {
      throw new CanonicalFormError(
        meta,
        `mixes ${kind} and ${thisKind} records; a stream carries one kind`,
      );
    }

    if (fields !== null && thisKind === "log") {
      // Exact keys in exact order: a missing declared field, an undeclared extra,
      // or a reordering all mean the stream is not what its manifest says.
      const keys = Object.keys(record).join(",");
      if (keys !== fields) {
        throw new CanonicalFormError(
          meta,
          `log ${describe(record)} has fields [${keys}], expected [${fields}]`,
        );
      }
      const txHash = (record as { transactionHash?: unknown }).transactionHash;
      if (txHash !== undefined && (typeof txHash !== "string" || !TX_HASH.test(txHash))) {
        throw new CanonicalFormError(
          meta,
          `log ${describe(record)} has a malformed transactionHash ${String(txHash)}`,
        );
      }
    }

    // Before anything parses them: BigInt also takes decimal, empty or numeric
    // values the format does not allow, and throws a bare SyntaxError on the rest.
    const malformed = malformedQuantity(record);
    if (malformed !== null) {
      throw new CanonicalFormError(meta, `record ${malformed}`);
    }

    const block = BigInt(record.blockNumber);
    if (block < from || block >= to) {
      throw new CanonicalFormError(
        meta,
        `record at block ${record.blockNumber} is outside [${meta.fromBlock},${meta.toBlock})`,
      );
    }

    const key = sortKey(record);
    if (prevKey !== null && compareKeys(key, prevKey) <= 0) {
      throw new CanonicalFormError(
        meta,
        `records not strictly ascending at ${describe(record)}`,
      );
    }
    prevKey = key;
  }
}
