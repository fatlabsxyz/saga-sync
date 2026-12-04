// Reader conformance cases, shared with the Rust reader (rust/saga-client).
//
// This file generates `conformance/log-streams.json` at the repo root and runs
// every case against the TS Client. The Rust reader runs the same file, so the
// two readers have to agree on what a publication may contain. To change a case,
// edit it here and run:
//
//   UPDATE_CONFORMANCE=1 pnpm vitest run packages/client/src/conformance.test.ts
//
// A case lists the files a publisher serves, then either reads a stream or lists
// stream keys. The result is the (blockNumber, logIndex) of every log read, the
// keys listed, or the kind of error. Error kinds are deliberately coarse, since
// each reader words its errors differently:
//
//   - "signature": a pinned key, and no valid signature from it
//   - "stream":    the manifest or the stream's entry is malformed
//   - "chunk":     a chunk's content doesn't match its entry, or isn't canonical
//   - "request":   the read names something the publication doesn't have: an
//                  unknown stream, an address that no stream (or several) tracks,
//                  or a filter value the stream doesn't track
//
// A read names its stream by key, or by an address that exactly one stream
// tracks (optionally on one chain); the latter reads only that address's logs.
// `addresses` and `eventTopics` keep only matching logs, case-insensitively.
// A list returns every key, or with `prefix` the keys of that family: the prefix
// itself and keys extending it by a "-" segment.
//
// A read with `records: "entities"` reads entity records (SPEC §3.4); each is
// compared by its four fixed fields and its payload as compact JSON. Both readers
// require the payload to be compact with no repeated field. The TS client also
// requires a JSON.parse/JSON.stringify round trip to be exact, which no case
// tests, since the Rust reader can't reproduce JavaScript's number formatting.
//
// Reads always cover whole chunks: the readers differ, by design, in how they
// treat a range that a stream doesn't fully cover, or that splits a chunk.

import { describe, it, expect } from "vitest";
import { readFileSync, writeFileSync } from "node:fs";
import { gzipSync } from "node:zlib";
import { fileURLToPath } from "node:url";
import {
  ManifestSignatureError,
  encodeSignatureEnvelope,
  publicKeyFromSecret,
  sha256Hex,
  signManifest,
} from "@saga-sync/core";
import type { Store } from "@saga-sync/core";
import "@saga-sync/core/secp256k1";
import { secp256k1 } from "@noble/curves/secp256k1.js";
import { sha256 } from "@noble/hashes/sha2.js";
import { Client, StreamRequestError } from "./client.js";
import { CanonicalFormError, DigestMismatchError, StreamFormError } from "./verify.js";

const FILE = fileURLToPath(new URL("../../../conformance/log-streams.json", import.meta.url));

// An entity record as read: its four fixed fields, and the rest as compact JSON.
type EntityResult = {
  entity: string;
  blockNumber: string;
  transactionIndex: string;
  opIndex: string;
  payload: string;
};

type ErrorKind = "signature" | "stream" | "chunk" | "request";
type Reader = "ts" | "rust";

type Case = {
  name: string;
  description: string;
  // Files the publisher serves. `text` is served as is; `jsonl` is a chunk's
  // uncompressed content, served gzip-compressed (unless `compression` is "none").
  files: Record<string, { text: string } | { jsonl: string }>;
  compression?: "none";
  // Pinned keys; a valid signature by any one is enough.
  publicKeys?: string[];
  read?: {
    stream?: string;
    byAddress?: { address: string; chainId?: string };
    fromBlock: string;
    toBlock: string;
    addresses?: string[];
    eventTopics?: string[];
    // "entities" reads a stream of entity records (SPEC §3.4); the default is logs.
    records?: "entities";
  };
  list?: { prefix?: string };
  expect:
    | { logs: [string, string][] }
    | { entities: EntityResult[] }
    | { keys: string[] }
    | { error: ErrorKind };
  // Readers that don't implement what the case needs yet, and why.
  unsupported?: Partial<Record<Reader, string>>;
};

// --- building blocks ----------------------------------------------------------

const ADDRESS = `0x${"a1".repeat(20)}`;
const TOPIC = `0x${"b2".repeat(32)}`;
const TOPIC_ARG = `0x${"c3".repeat(32)}`;
const TX = `0x${"d4".repeat(32)}`;
const SECRET = `0x${"01".repeat(32)}`;
const OTHER_SECRET = `0x${"02".repeat(32)}`;
const PUBLIC_KEY = publicKeyFromSecret(SECRET);
const SECP_SECRET = `0x${"03".repeat(32)}`;
const SECP_PUBLIC_KEY = publicKeyFromSecret(SECP_SECRET, "secp256k1");
const SECP_UNCOMPRESSED_KEY = `0x${Buffer.from(
  secp256k1.getPublicKey(Buffer.from(SECP_SECRET.slice(2), "hex"), false),
).toString("hex")}`;

const hex = (n: number): string => `0x${n.toString(16)}`;

type Log = Record<string, unknown>;

// A canonical log, as the producer writes it (SPEC §3.3).
function log(block: number, index = 0, extra: Log = {}): Log {
  return {
    contractAddress: ADDRESS,
    eventTopic: TOPIC,
    topics: [TOPIC, TOPIC_ARG],
    data: "0x1234",
    blockNumber: hex(block),
    logIndex: hex(index),
    ...extra,
  };
}

const jsonl = (logs: Log[]): string => logs.map((l) => JSON.stringify(l) + "\n").join("");

type ChunkSpec = { from: number; to: number; content: string; hot?: boolean; digest?: string };

function chunkFile(c: ChunkSpec, stream = "s"): string {
  return `${stream}-[${hex(c.from)},${hex(c.to)})${c.hot ? ".hot" : ""}.jsonl.gz`;
}

// A chunk's `size` in the manifest. Readers only use it as a hint, so it need
// not match the bytes a runner serves, but it must not depend on the machine:
// zlib builds compress the same input differently (Node on macOS links the
// system zlib, the official Linux builds bundle Chromium's), and a size taken
// from gzipSync would make this file differ between a laptop and CI. This is
// the length of a valid gzip file holding the content uncompressed, in stored
// deflate blocks: a 10-byte header, 5 bytes per block of up to 65535 bytes (an
// empty one for no content), the content, and an 8-byte trailer.
function storedGzipSize(contentBytes: number): number {
  const blocks = Math.max(1, Math.ceil(contentBytes / 65535));
  return 10 + 5 * blocks + contentBytes + 8;
}

function chunkEntry(c: ChunkSpec, stream = "s"): Record<string, unknown> {
  return {
    fromBlock: hex(c.from),
    toBlock: hex(c.to),
    file: chunkFile(c, stream),
    size: hex(storedGzipSize(Buffer.byteLength(c.content))),
    digest: { type: "sha256", data: c.digest ?? sha256Hex(new TextEncoder().encode(c.content)) },
  };
}

type PublicationSpec = {
  chunks: ChunkSpec[];
  extraLogFields?: string[];
  // Changes the stream entry after it is built, for malformed manifests.
  entry?: (entry: Record<string, unknown>) => void;
  compression?: string;
};

// The manifest text and chunk files of a one-stream publication. The last chunk
// with `hot` set becomes the hot head.
function publication(spec: PublicationSpec): Record<string, { text: string } | { jsonl: string }> {
  const sealed = spec.chunks.filter((c) => !c.hot);
  const hot = spec.chunks.find((c) => c.hot);
  const entry: Record<string, unknown> = {
    protocol: "conformance",
    chainId: "0x1",
    trackedAddresses: [ADDRESS],
    trackedEventTopics: [TOPIC],
    ...(spec.extraLogFields ? { extraLogFields: spec.extraLogFields } : {}),
    chunks: sealed.map((c) => chunkEntry(c)),
    ...(hot ? { hotHead: chunkEntry(hot) } : {}),
  };
  spec.entry?.(entry);
  const manifest = {
    version: 1,
    compression: spec.compression ?? "gzip",
    availableProtocols: { s: entry },
  };
  const files: Record<string, { text: string } | { jsonl: string }> = {
    "index.json": { text: JSON.stringify(manifest, null, 2) + "\n" },
  };
  for (const c of spec.chunks) files[chunkFile(c)] = { jsonl: c.content };
  return files;
}

const read = (from: number, to: number) => ({ stream: "s", fromBlock: hex(from), toBlock: hex(to) });

// Several streams, each one sealed chunk over [0x10, 0x20).
type StreamSpec = { chainId?: string; addresses: string[]; topics: string[]; logs: Log[] };
function streams(specs: Record<string, StreamSpec>): Case["files"] {
  const files: Case["files"] = {};
  const entries: Record<string, unknown> = {};
  for (const [id, spec] of Object.entries(specs).sort(([a], [b]) => (a < b ? -1 : 1))) {
    const chunk = { from: 0x10, to: 0x20, content: jsonl(spec.logs) };
    entries[id] = {
      protocol: "conformance",
      ...(spec.chainId ? { chainId: spec.chainId } : {}),
      trackedAddresses: spec.addresses,
      trackedEventTopics: spec.topics,
      chunks: [chunkEntry(chunk, id)],
    };
    files[chunkFile(chunk, id)] = { jsonl: chunk.content };
  }
  const manifest = { version: 1, compression: "gzip", availableProtocols: entries };
  files["index.json"] = { text: JSON.stringify(manifest, null, 2) + "\n" };
  return files;
}
const logs = (...pairs: [number, number][]): { logs: [string, string][] } => ({
  logs: pairs.map(([b, i]) => [hex(b), hex(i)]),
});

const manifestText = (files: Case["files"]): string => (files["index.json"] as { text: string }).text;
const sign = (files: Case["files"], secret = SECRET): string =>
  signManifest(new TextEncoder().encode(manifestText(files)), secret);
const envelope = (entries: { alg: string; publicKey?: string; signature: string }[]): string =>
  new TextDecoder().decode(encodeSignatureEnvelope(entries as never));

// One valid chunk [0x10, 0x20) with three logs, used by the chunk-content cases.
function oneChunk(content: string, extra: Partial<PublicationSpec> = {}): Case["files"] {
  return publication({ chunks: [{ from: 0x10, to: 0x20, content }], ...extra });
}

// --- the cases -----------------------------------------------------------------

function signed(): Case["files"] {
  return publication({ chunks: [{ from: 0x10, to: 0x20, content: jsonl([log(0x10)]) }] });
}

export function buildCases(): Case[] {
  const cases: Case[] = [];
  const add = (c: Case): void => {
    cases.push(c);
  };

  // Valid publications.
  add({
    name: "valid/sealed-chunks",
    description: "Two sealed chunks, read in full.",
    files: publication({
      chunks: [
        { from: 0x10, to: 0x20, content: jsonl([log(0x10), log(0x11, 0), log(0x11, 3)]) },
        { from: 0x20, to: 0x30, content: jsonl([log(0x2f, 7)]) },
      ],
    }),
    read: read(0x10, 0x30),
    expect: logs([0x10, 0], [0x11, 0], [0x11, 3], [0x2f, 7]),
  });
  add({
    name: "valid/hot-head",
    description: "Sealed chunks followed by a hot head.",
    files: publication({
      chunks: [
        { from: 0x10, to: 0x20, content: jsonl([log(0x10)]) },
        { from: 0x20, to: 0x28, content: jsonl([log(0x27)]), hot: true },
      ],
    }),
    read: read(0x10, 0x28),
    expect: logs([0x10, 0], [0x27, 0]),
  });
  add({
    name: "valid/hot-head-overlap",
    description:
      "A hot head left over from a crash overlaps the sealed chunks. The sealed chunks are authoritative for their blocks, so the hot head's records for them are dropped, not returned twice.",
    files: publication({
      chunks: [
        { from: 0x10, to: 0x20, content: jsonl([log(0x10), log(0x1c)]) },
        { from: 0x18, to: 0x30, content: jsonl([log(0x1c), log(0x2f)]), hot: true },
      ],
    }),
    read: read(0x10, 0x30),
    expect: logs([0x10, 0], [0x1c, 0], [0x2f, 0]),
  });
  add({
    name: "valid/hot-head-covered",
    description: "A hot head wholly inside the sealed chunks is ignored, and covers no further blocks.",
    files: publication({
      chunks: [
        { from: 0x10, to: 0x20, content: jsonl([log(0x10), log(0x1c)]) },
        { from: 0x18, to: 0x20, content: jsonl([log(0x1c)]), hot: true },
      ],
    }),
    read: read(0x10, 0x20),
    expect: logs([0x10, 0], [0x1c, 0]),
  });
  add({
    name: "valid/only-hot-head",
    description: "A stream with nothing sealed yet.",
    files: publication({ chunks: [{ from: 0x10, to: 0x18, content: jsonl([log(0x10)]), hot: true }] }),
    read: read(0x10, 0x18),
    expect: logs([0x10, 0]),
  });
  add({
    name: "valid/empty-chunk",
    description: "A scanned range with no logs is a zero-byte chunk.",
    files: publication({
      chunks: [
        { from: 0x10, to: 0x20, content: "" },
        { from: 0x20, to: 0x30, content: jsonl([log(0x20)]) },
      ],
    }),
    read: read(0x10, 0x30),
    expect: logs([0x20, 0]),
  });
  add({
    name: "valid/transaction-hash",
    description: "A stream that declares transactionHash carries it on every log.",
    files: oneChunk(jsonl([log(0x10, 0, { transactionHash: TX }), log(0x12, 1, { transactionHash: TX })]), {
      extraLogFields: ["transactionHash"],
    }),
    read: read(0x10, 0x20),
    expect: logs([0x10, 0], [0x12, 1]),
  });
  add({
    name: "valid/one-topic-no-data",
    description: "A log with only its event topic and empty data.",
    files: oneChunk(jsonl([log(0x10, 0, { topics: [TOPIC], data: "0x" })])),
    read: read(0x10, 0x20),
    expect: logs([0x10, 0]),
  });
  add({
    name: "valid/uncompressed",
    description: 'A publication with `compression: "none"` serves plain JSONL.',
    files: oneChunk(jsonl([log(0x10)]), { compression: "none" }),
    compression: "none",
    read: read(0x10, 0x20),
    expect: logs([0x10, 0]),
    unsupported: { ts: "the TS client only reads gzip chunks" },
  });

  // Signatures.
  {
    const files = signed();
    files["index.json.sigs"] = {
      text: envelope([{ alg: "ed25519", publicKey: PUBLIC_KEY, signature: sign(files) }]),
    };
    add({
      name: "signature/envelope",
      description: "A valid Ed25519 signature in index.json.sigs.",
      files,
      publicKeys: [PUBLIC_KEY],
      read: read(0x10, 0x20),
      expect: logs([0x10, 0]),
    });
  }
  {
    const files = signed();
    files["index.json.sig"] = { text: sign(files) + "\n" };
    add({
      name: "signature/legacy-file",
      description: "Only the bare-hex index.json.sig, as older publishers wrote.",
      files,
      publicKeys: [PUBLIC_KEY],
      read: read(0x10, 0x20),
      expect: logs([0x10, 0]),
    });
  }
  {
    const files = signed();
    files["index.json.sigs"] = {
      text: envelope([
        { alg: "future-alg", signature: "0x1234" },
        { alg: "ed25519", publicKey: PUBLIC_KEY, signature: sign(files) },
      ]),
    };
    add({
      name: "signature/skips-unknown-algorithms",
      description: "Entries of algorithms a reader doesn't know are skipped (SPEC §9.1).",
      files,
      publicKeys: [PUBLIC_KEY],
      read: read(0x10, 0x20),
      expect: logs([0x10, 0]),
    });
  }
  add({
    name: "signature/missing",
    description: "A pinned key makes the signature mandatory.",
    files: signed(),
    publicKeys: [PUBLIC_KEY],
    read: read(0x10, 0x20),
    expect: { error: "signature" },
  });
  {
    const files = signed();
    // The entry names the pinned key, but another key made the signature.
    files["index.json.sigs"] = {
      text: envelope([{ alg: "ed25519", publicKey: PUBLIC_KEY, signature: sign(files, OTHER_SECRET) }]),
    };
    add({
      name: "signature/other-key",
      description: "A signature from another key, whatever the entry claims.",
      files,
      publicKeys: [PUBLIC_KEY],
      read: read(0x10, 0x20),
      expect: { error: "signature" },
    });
  }
  {
    const files = signed();
    files["index.json.sig"] = {
      text: signManifest(new TextEncoder().encode(manifestText(files) + " "), SECRET) + "\n",
    };
    add({
      name: "signature/other-bytes",
      description: "A signature over different manifest bytes.",
      files,
      publicKeys: [PUBLIC_KEY],
      read: read(0x10, 0x20),
      expect: { error: "signature" },
    });
  }
  {
    const files = signed();
    files["index.json.sigs"] = {
      text: envelope([{ alg: "ed25519", publicKey: PUBLIC_KEY, signature: sign(files, OTHER_SECRET) }]),
    };
    files["index.json.sig"] = { text: sign(files) + "\n" };
    add({
      name: "signature/envelope-wins",
      description: "When the envelope exists, it is the one checked, even if index.json.sig is valid.",
      files,
      publicKeys: [PUBLIC_KEY],
      read: read(0x10, 0x20),
      expect: { error: "signature" },
    });
  }

  // secp256k1 (SPEC §9.1): ECDSA over sha256(sha256(manifest)), and several pinned keys.
  const withBothAlgorithms = (): Case["files"] => {
    const files = signed();
    const bytes = new TextEncoder().encode(manifestText(files));
    files["index.json.sigs"] = {
      text: envelope([
        { alg: "ed25519", publicKey: PUBLIC_KEY, signature: sign(files) },
        { alg: "secp256k1", publicKey: SECP_PUBLIC_KEY, signature: signManifest(bytes, SECP_SECRET, "secp256k1") },
      ]),
    };
    return files;
  };
  add({
    name: "signature/secp256k1",
    description: "A secp256k1 key verifies its own entry in the envelope.",
    files: withBothAlgorithms(),
    publicKeys: [SECP_PUBLIC_KEY],
    read: read(0x10, 0x20),
    expect: logs([0x10, 0]),
  });
  add({
    name: "signature/secp256k1-uncompressed-key",
    description: "A secp256k1 key may be pinned in its 65-byte uncompressed form.",
    files: withBothAlgorithms(),
    publicKeys: [SECP_UNCOMPRESSED_KEY],
    read: read(0x10, 0x20),
    expect: logs([0x10, 0]),
  });
  add({
    name: "signature/any-pinned-key",
    description: "With several keys pinned, a valid signature by any one is enough.",
    files: withBothAlgorithms(),
    publicKeys: [publicKeyFromSecret(OTHER_SECRET), SECP_PUBLIC_KEY],
    read: read(0x10, 0x20),
    expect: logs([0x10, 0]),
  });
  {
    const files = signed();
    const bytes = new TextEncoder().encode(manifestText(files));
    // ECDSA over a single SHA-256 is not the scheme.
    const single = secp256k1.sign(sha256(bytes), Buffer.from(SECP_SECRET.slice(2), "hex"), { prehash: false });
    files["index.json.sigs"] = {
      text: envelope([
        { alg: "secp256k1", publicKey: SECP_PUBLIC_KEY, signature: `0x${Buffer.from(single).toString("hex")}` },
      ]),
    };
    add({
      name: "signature/secp256k1-single-hash",
      description: "A secp256k1 signature over sha256(manifest) instead of sha256(sha256(manifest)).",
      files,
      publicKeys: [SECP_PUBLIC_KEY],
      read: read(0x10, 0x20),
      expect: { error: "signature" },
    });
  }
  {
    const files = signed();
    files["index.json.sig"] = { text: sign(files) + "\n" };
    add({
      name: "signature/secp256k1-legacy-file",
      description: "index.json.sig only holds an Ed25519 signature, so it can't satisfy a secp256k1 key.",
      files,
      publicKeys: [SECP_PUBLIC_KEY],
      read: read(0x10, 0x20),
      expect: { error: "signature" },
    });
  }

  // Listing streams, and choosing what to read.
  {
    const empty = { addresses: [ADDRESS], topics: [TOPIC], logs: [] };
    const files = streams({
      "tornado-cash-1-eth-0.1": empty,
      "tornado-cash-1-eth-1": empty,
      "tornado-cash-10-eth-1": empty,
      "railgun-1-smartwallet": empty,
    });
    const list = (name: string, description: string, prefix: string | undefined, keys: string[]) =>
      add({
        name: `list/${name}`,
        description,
        files,
        list: prefix === undefined ? {} : { prefix },
        expect: { keys },
      });
    list("all", "Every stream key, sorted.", undefined, [
      "railgun-1-smartwallet",
      "tornado-cash-1-eth-0.1",
      "tornado-cash-1-eth-1",
      "tornado-cash-10-eth-1",
    ]);
    list("family", "A prefix matches keys that extend it by a \"-\" segment, not any key it starts.", "tornado-cash-1", [
      "tornado-cash-1-eth-0.1",
      "tornado-cash-1-eth-1",
    ]);
    list("exact-key", "A prefix that is a whole key matches that key.", "railgun-1-smartwallet", ["railgun-1-smartwallet"]);
    list("no-match", "A prefix that matches nothing lists nothing.", "privacy-pools", []);
  }
  {
    const A = `0x${"a1".repeat(20)}`;
    const B = `0x${"b1".repeat(20)}`;
    const C = `0x${"c1".repeat(20)}`;
    const SHARED = `0x${"d1".repeat(20)}`;
    const T1 = TOPIC;
    const T2 = `0x${"e2".repeat(32)}`;
    const from = (address: string, topic: string, block: number): Log =>
      log(block, 0, { contractAddress: address, eventTopic: topic, topics: [topic] });
    const files = streams({
      pool: {
        chainId: "0x1",
        addresses: [A, B],
        topics: [T1, T2],
        logs: [from(A, T1, 0x10), from(B, T1, 0x11), from(A, T2, 0x12), from(B, T2, 0x13)],
      },
      other: { chainId: "0x1", addresses: [C], topics: [T1], logs: [from(C, T1, 0x14)] },
      "shared-mainnet": { chainId: "0x1", addresses: [SHARED], topics: [T1], logs: [from(SHARED, T1, 0x15)] },
      "shared-sepolia": { chainId: "0xaa36a7", addresses: [SHARED], topics: [T1], logs: [from(SHARED, T1, 0x16)] },
    });
    const whole = { fromBlock: "0x10", toBlock: "0x20" };
    const reads: [string, string, NonNullable<Case["read"]>, Case["expect"]][] = [
      ["read/by-address", "Reads the stream that tracks the address, and only that address's logs.",
        { byAddress: { address: A }, ...whole }, logs([0x10, 0], [0x12, 0])],
      ["read/by-address-and-chain", "A chain picks between streams that track the same address.",
        { byAddress: { address: SHARED, chainId: "0xaa36a7" }, ...whole }, logs([0x16, 0])],
      ["read/by-address-any-case", "Addresses match whatever their case.",
        { byAddress: { address: A.toUpperCase().replace("0X", "0x") }, ...whole }, logs([0x10, 0], [0x12, 0])],
      ["read/filter-addresses", "Keeps only logs from the given addresses.",
        { stream: "pool", addresses: [B], ...whole }, logs([0x11, 0], [0x13, 0])],
      ["read/filter-event-topics", "Keeps only logs with the given event topics.",
        { stream: "pool", eventTopics: [T2], ...whole }, logs([0x12, 0], [0x13, 0])],
      ["read/filter-both", "Both filters apply together.",
        { stream: "pool", addresses: [A], eventTopics: [T2], ...whole }, logs([0x12, 0])],
      ["request/unknown-stream", "Reading a stream the manifest doesn't have is an error, not an empty read.",
        { stream: "nope", ...whole }, { error: "request" }],
      ["request/address-not-tracked", "No stream tracks the address.",
        { byAddress: { address: `0x${"f1".repeat(20)}` }, ...whole }, { error: "request" }],
      ["request/address-on-another-chain", "The stream that tracks the address is on another chain.",
        { byAddress: { address: A, chainId: "0x5" }, ...whole }, { error: "request" }],
      ["request/address-ambiguous", "Several streams track the address, so it doesn't name one.",
        { byAddress: { address: SHARED }, ...whole }, { error: "request" }],
      ["request/filter-untracked-address", "Filtering on an address the stream doesn't track is an error.",
        { stream: "pool", addresses: [C], ...whole }, { error: "request" }],
      ["request/filter-untracked-topic", "Filtering on an event topic the stream doesn't track is an error.",
        { stream: "pool", eventTopics: [`0x${"99".repeat(32)}`], ...whole }, { error: "request" }],
    ];
    for (const [name, description, r, expected] of reads) {
      add({ name, description, files, read: r, expect: expected });
    }
  }

  // Entity records (SPEC §3.4).
  {
    const entity = (block: number, tx: number, op: number, payload: Record<string, unknown> = {}, kind = "railgun-operation") =>
      ({ entity: kind, blockNumber: hex(block), transactionIndex: hex(tx), opIndex: hex(op), ...payload }) as Log;
    const result = (e: Log): EntityResult => {
      const { entity: kind, blockNumber, transactionIndex, opIndex, ...payload } = e as Record<string, string>;
      return { entity: kind!, blockNumber: blockNumber!, transactionIndex: transactionIndex!, opIndex: opIndex!, payload: JSON.stringify(payload) };
    };
    const entityRead = { ...read(0x10, 0x20), records: "entities" as const };
    const good = [
      entity(0x10, 0, 0, {
        boundParamsHash: `0x${"0".repeat(62)}ab`,
        nullifiers: [TOPIC, TOPIC_ARG],
        hasUnshield: true,
        utxoTreeIn: 3,
        note: "a \"quoted\" }, é",
        nested: { list: [1, null, false] },
      }),
      entity(0x10, 0, 1),
      entity(0x10, 1, 0, { boundParamsHash: TX }),
      entity(0x12, 0, 0, {}, "other-kind"),
    ];
    add({
      name: "valid/entities",
      description: "Entity records, ordered by (blockNumber, transactionIndex, opIndex), with opaque payloads.",
      files: oneChunk(jsonl(good)),
      read: entityRead,
      expect: { entities: good.map(result) },
    });
    const badEntities = (name: string, description: string, content: string) =>
      add({
        name: `chunk/${name}`,
        description,
        files: oneChunk(content),
        read: entityRead,
        expect: { error: "chunk" },
      });
    const fixed = (block = 0x10) => JSON.stringify(entity(block, 0, 0));
    badEntities("entity-order", "Entity records are sorted by (blockNumber, transactionIndex, opIndex).",
      jsonl([entity(0x10, 1, 0), entity(0x10, 0, 5)]));
    badEntities("entity-duplicate", "No two entity records share a position.", jsonl([entity(0x10, 0, 1), entity(0x10, 0, 1)]));
    badEntities("entity-outside-range", "Every entity record is inside the chunk's range.", jsonl([entity(0x20, 0, 0)]));
    badEntities("entity-field-order", "entity, blockNumber, transactionIndex and opIndex come first, in that order.",
      JSON.stringify({ blockNumber: "0x10", entity: "railgun-operation", transactionIndex: "0x0", opIndex: "0x0" }) + "\n");
    badEntities("entity-padded-quantity", "The ordering fields have no leading zeros.", jsonl([entity(0x10, 0, 0)]).replace('"opIndex":"0x0"', '"opIndex":"0x00"'));
    badEntities("entity-whitespace", "Entity records are compact JSON.", fixed().replace('"entity":', '"entity": ') + "\n");
    badEntities("entity-payload-whitespace", "The payload is compact JSON too.", fixed().replace(/}$/, ',"a": 1}') + "\n");
    badEntities("entity-duplicate-payload-field", "No payload field appears twice.", fixed().replace(/}$/, ',"a":1,"a":2}') + "\n");
    badEntities("entity-repeats-fixed-field", "The payload doesn't repeat one of the four fixed fields.", fixed().replace(/}$/, ',"opIndex":"0x1"}') + "\n");
    badEntities("entity-kind-not-string", "entity is a string.", fixed().replace('"entity":"railgun-operation"', '"entity":5') + "\n");
    badEntities("entity-mixed-records", "A stream of entity records holds no logs (SPEC §3.4).", jsonl([entity(0x10, 0, 0), log(0x11)]));
  }

  // Malformed streams.
  const twoChunks = (first: [number, number], second: [number, number], hot = false): Case["files"] =>
    publication({
      chunks: [
        { from: first[0], to: first[1], content: jsonl([log(first[0])]) },
        { from: second[0], to: second[1], content: jsonl([log(second[1] - 1)]), hot },
      ],
    });
  add({
    name: "stream/gap",
    description: "Sealed chunks must be contiguous.",
    files: twoChunks([0x10, 0x20], [0x21, 0x30]),
    read: read(0x10, 0x30),
    expect: { error: "stream" },
  });
  add({
    name: "stream/overlap",
    description: "Sealed chunks must not overlap.",
    files: twoChunks([0x10, 0x20], [0x18, 0x30]),
    read: read(0x10, 0x30),
    expect: { error: "stream" },
  });
  add({
    name: "stream/hot-head-gap",
    description: "The hot head must start where the sealed chunks end, not after them.",
    files: twoChunks([0x10, 0x20], [0x21, 0x30], true),
    read: read(0x10, 0x30),
    expect: { error: "stream" },
  });
  add({
    name: "stream/inverted-chunk",
    description: "A chunk can't end before it starts.",
    files: oneChunk(jsonl([log(0x10)]), {
      entry: (e) => {
        const chunk = (e.chunks as Record<string, unknown>[])[0]!;
        chunk.fromBlock = "0x30";
      },
    }),
    read: read(0x10, 0x20),
    expect: { error: "stream" },
  });
  add({
    name: "stream/digest-type",
    description: "sha256 is the only digest type.",
    files: oneChunk(jsonl([log(0x10)]), {
      entry: (e) => {
        ((e.chunks as Record<string, unknown>[])[0]!.digest as Record<string, unknown>).type = "md5";
      },
    }),
    read: read(0x10, 0x20),
    expect: { error: "stream" },
  });
  add({
    name: "stream/non-canonical-quantity",
    description: "Block numbers in the manifest are minimal lowercase hex.",
    files: oneChunk(jsonl([log(0x10)]), {
      entry: (e) => {
        (e.chunks as Record<string, unknown>[])[0]!.toBlock = "0x020";
      },
    }),
    read: read(0x10, 0x20),
    expect: { error: "stream" },
  });
  add({
    name: "stream/unknown-compression",
    description: "A reader can't decode a compression it doesn't know.",
    files: oneChunk(jsonl([log(0x10)]), { compression: "zstd" }),
    read: read(0x10, 0x20),
    expect: { error: "stream" },
  });
  add({
    name: "stream/unknown-extra-field",
    description: "transactionHash is the only optional log field.",
    files: oneChunk(jsonl([log(0x10)]), { extraLogFields: ["blockHash"] }),
    read: read(0x10, 0x20),
    expect: { error: "stream" },
  });

  // Chunks whose content is wrong or not canonical.
  const badChunk = (name: string, description: string, content: string, extra: Partial<PublicationSpec> = {}) =>
    add({
      name: `chunk/${name}`,
      description,
      files: oneChunk(content, extra),
      read: read(0x10, 0x20),
      expect: { error: "chunk" },
    });
  add({
    name: "chunk/digest-mismatch",
    description: "The content doesn't match the digest in the manifest.",
    files: publication({
      chunks: [
        { from: 0x10, to: 0x20, content: jsonl([log(0x10)]), digest: sha256Hex(new TextEncoder().encode("other")) },
      ],
    }),
    read: read(0x10, 0x20),
    expect: { error: "chunk" },
  });
  badChunk("out-of-order", "Logs are sorted by (blockNumber, logIndex).", jsonl([log(0x11), log(0x10)]));
  badChunk("out-of-order-index", "Logs in one block are sorted by logIndex.", jsonl([log(0x10, 2), log(0x10, 1)]));
  badChunk("duplicate", "No two logs share a (blockNumber, logIndex).", jsonl([log(0x10, 1), log(0x10, 1)]));
  badChunk("before-range", "Every log is inside the chunk's range.", jsonl([log(0x0f)]));
  badChunk("at-range-end", "A chunk's toBlock is exclusive.", jsonl([log(0x20)]));
  badChunk("event-topic", "eventTopic equals topics[0].", jsonl([log(0x10, 0, { eventTopic: TOPIC_ARG })]));
  badChunk("no-topics", "A log has at least its event topic.", jsonl([log(0x10, 0, { topics: [] })]));
  badChunk(
    "undeclared-transaction-hash",
    "transactionHash appears only in streams that declare it.",
    jsonl([log(0x10, 0, { transactionHash: TX })]),
  );
  badChunk(
    "missing-transaction-hash",
    "A stream that declares transactionHash carries it on every log.",
    jsonl([log(0x10, 0, { transactionHash: TX }), log(0x11)]),
    { extraLogFields: ["transactionHash"] },
  );
  badChunk("unknown-field", "A log has no other fields.", jsonl([log(0x10, 0, { removed: false })]));
  {
    const { blockNumber, logIndex, ...rest } = log(0x10);
    badChunk(
      "field-order",
      "Fields are in canonical order.",
      JSON.stringify({ blockNumber, logIndex, ...rest }) + "\n",
    );
  }
  badChunk("uppercase-hex", "Hex values are lowercase.", jsonl([log(0x10, 0, { contractAddress: ADDRESS.toUpperCase().replace("0X", "0x") })]));
  badChunk("padded-quantity", "Quantities have no leading zeros.", jsonl([log(0x10, 0, { logIndex: "0x00" })]));
  badChunk("whitespace", "Lines are compact JSON.", JSON.stringify(log(0x10), null, 1).replace(/\n/g, "") + "\n");
  badChunk("missing-newline", "Every line ends with a newline, including the last.", jsonl([log(0x10)]).trimEnd());
  badChunk("blank-line", "There are no empty lines.", jsonl([log(0x10)]) + "\n" + jsonl([log(0x11)]));
  badChunk("not-json", "Every line is a JSON object.", "not json\n");
  badChunk(
    "mixed-records",
    "A stream carries logs or entity records, never both (SPEC §3.4).",
    jsonl([log(0x10)]) +
      JSON.stringify({ entity: "railgun-operation", blockNumber: "0x11", transactionIndex: "0x0", opIndex: "0x0" }) +
      "\n",
  );

  return cases;
}

export function buildFile(): string {
  return JSON.stringify({ version: 1, cases: buildCases() }, null, 2) + "\n";
}

// --- running the cases against the TS client -----------------------------------

class CaseStore implements Store {
  constructor(private readonly c: Case) {}
  async get(key: string): Promise<Uint8Array | null> {
    const file = this.c.files[key];
    if (!file) return null;
    if ("text" in file) return new TextEncoder().encode(file.text);
    const bytes = Buffer.from(file.jsonl);
    return this.c.compression === "none" ? bytes : gzipSync(bytes);
  }
  async put(): Promise<void> {
    throw new Error("read-only");
  }
  async delete(): Promise<void> {
    throw new Error("read-only");
  }
  async list(): Promise<string[]> {
    return [];
  }
}

function errorKind(err: unknown): ErrorKind | "other" {
  if (err instanceof ManifestSignatureError) return "signature";
  if (err instanceof StreamFormError) return "stream";
  if (err instanceof StreamRequestError) return "request";
  if (err instanceof DigestMismatchError || err instanceof CanonicalFormError) return "chunk";
  return "other";
}

async function runCase(c: Case): Promise<Case["expect"]> {
  const client = new Client({ source: new CaseStore(c), ...(c.publicKeys ? { publicKey: c.publicKeys } : {}) });
  if (c.list) return { keys: await client.listProtocols(c.list.prefix) };
  const r = c.read!;
  const target = r.byAddress
    ? { address: r.byAddress.address as `0x${string}`, ...(r.byAddress.chainId ? { chainId: r.byAddress.chainId as `0x${string}` } : {}) }
    : r.stream!;
  const found: [string, string][] = [];
  const entities: EntityResult[] = [];
  try {
    for await (const record of client.streamEvents(target, {
      fromBlock: BigInt(r.fromBlock),
      toBlock: BigInt(r.toBlock),
      ...(r.addresses ? { addresses: r.addresses as `0x${string}`[] } : {}),
      ...(r.eventTopics ? { eventTopics: r.eventTopics as `0x${string}`[] } : {}),
    })) {
      if (r.records === "entities") {
        // A log in an entity read can't match the expected entities.
        const { entity, blockNumber, transactionIndex, opIndex, ...payload } = record as Record<string, unknown>;
        entities.push({
          entity: entity as string,
          blockNumber: blockNumber as string,
          transactionIndex: transactionIndex as string,
          opIndex: opIndex as string,
          payload: JSON.stringify(payload),
        });
      } else {
        found.push([record.blockNumber, (record as { logIndex: string }).logIndex]);
      }
    }
  } catch (err) {
    const kind = errorKind(err);
    if (kind === "other") throw err;
    return { error: kind };
  }
  return r.records === "entities" ? { entities } : { logs: found };
}

describe("conformance", () => {
  it("conformance/log-streams.json is up to date", () => {
    const generated = buildFile();
    if (process.env.UPDATE_CONFORMANCE) writeFileSync(FILE, generated);
    expect(readFileSync(FILE, "utf8"), "run with UPDATE_CONFORMANCE=1 to regenerate").toBe(generated);
  });

  const cases = buildCases();
  it("has unique case names", () => {
    expect(new Set(cases.map((c) => c.name)).size).toBe(cases.length);
  });

  for (const c of cases) {
    const skip = c.unsupported?.ts;
    (skip ? it.skip : it)(`${c.name}${skip ? ` (unsupported: ${skip})` : ""}`, async () => {
      expect(await runCase(c)).toEqual(c.expect);
    });
  }
});
