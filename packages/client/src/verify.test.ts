import { describe, it, expect } from "vitest";
import type { Hex } from "@saga-sync/core";
import type { ChunkMeta } from "@saga-sync/core";
import { sha256Hex } from "@saga-sync/core";
import type { CanonicalEvent } from "@saga-sync/core";
import {
  verifyDigest,
  DigestMismatchError,
  verifyChunkEvents,
  CanonicalFormError,
} from "./verify.js";

function metaFor(bytes: Buffer, digestOverride?: string): ChunkMeta {
  const data = (digestOverride ?? sha256Hex(bytes)) as Hex;
  return {
    fromBlock: "0x1",
    toBlock: "0x2",
    file: "p-[0x1,0x2).jsonl.gz",
    size: "0x0",
    digest: { type: "sha256", data },
  };
}

describe("verifyDigest", () => {
  const bytes = Buffer.from('{"blockNumber":"0x1"}\n', "utf8");

  it("passes when the digest matches", () => {
    expect(() => verifyDigest(metaFor(bytes), bytes)).not.toThrow();
  });

  it("throws DigestMismatchError when the bytes differ", () => {
    const meta = metaFor(bytes);
    expect(() => verifyDigest(meta, Buffer.from("tampered"))).toThrow(DigestMismatchError);
  });

  it("error carries expected and actual hexes", () => {
    const meta = metaFor(bytes);
    try {
      verifyDigest(meta, Buffer.from("tampered"));
      expect.unreachable();
    } catch (err) {
      expect(err).toBeInstanceOf(DigestMismatchError);
      const e = err as DigestMismatchError;
      expect(e.expected).toBe(meta.digest.data.toLowerCase());
      expect(e.actual).toMatch(/^0x[0-9a-f]+$/);
      expect(e.actual).not.toBe(e.expected);
    }
  });

  it("tolerates an un-prefixed, upper-case manifest digest", () => {
    const hex = sha256Hex(bytes).slice(2).toUpperCase();
    expect(() => verifyDigest(metaFor(bytes, hex), bytes)).not.toThrow();
  });

  it("rejects an unsupported digest type", () => {
    const meta = metaFor(bytes);
    (meta.digest as { type: string }).type = "blake3";
    expect(() => verifyDigest(meta, bytes)).toThrow(/unsupported digest type/);
  });
});

describe("verifyChunkEvents", () => {
  const ADDR = `0x${"ab".repeat(20)}` as Hex;
  const TOPIC = `0x${"de".repeat(32)}` as Hex;
  const ev = (block: number, logIndex = 0): CanonicalEvent => ({
    contractAddress: ADDR,
    eventTopic: TOPIC,
    topics: [TOPIC],
    data: "0x",
    blockNumber: `0x${block.toString(16)}`,
    logIndex: `0x${logIndex.toString(16)}`,
  });
  const rangeMeta = (from: number, to: number): ChunkMeta => ({
    fromBlock: `0x${from.toString(16)}`,
    toBlock: `0x${to.toString(16)}`,
    file: "p-[range).jsonl.gz",
    size: "0x0",
    digest: { type: "sha256", data: "0x0" },
  });

  it("passes for in-range, strictly ascending events", () => {
    const meta = rangeMeta(0x10, 0x20);
    expect(() =>
      verifyChunkEvents(meta, [ev(0x10), ev(0x10, 1), ev(0x12), ev(0x1f, 5)]),
    ).not.toThrow();
  });

  it("passes for an empty chunk", () => {
    expect(() => verifyChunkEvents(rangeMeta(0x10, 0x20), [])).not.toThrow();
  });

  it("throws when an event is below fromBlock", () => {
    expect(() => verifyChunkEvents(rangeMeta(0x10, 0x20), [ev(0xf)])).toThrow(CanonicalFormError);
  });

  describe("entity records", () => {
    const op = (block: number, tx: number, opIndex: number) =>
      ({
        entity: "railgun-operation",
        blockNumber: `0x${block.toString(16)}`,
        transactionIndex: `0x${tx.toString(16)}`,
        opIndex: `0x${opIndex.toString(16)}`,
      }) as never;

    it("passes for entities ascending by (block, transactionIndex, opIndex)", () => {
      expect(() =>
        verifyChunkEvents(rangeMeta(0x10, 0x20), [
          op(0x10, 0, 0),
          op(0x10, 0, 1),
          op(0x10, 5, 0),
          op(0x11, 0, 0),
        ]),
      ).not.toThrow();
    });

    it("throws when two entities share the full sort key", () => {
      expect(() =>
        verifyChunkEvents(rangeMeta(0x10, 0x20), [op(0x10, 2, 0), op(0x10, 2, 0)]),
      ).toThrow(CanonicalFormError);
    });

    it("throws on a descending opIndex within one transaction", () => {
      expect(() =>
        verifyChunkEvents(rangeMeta(0x10, 0x20), [op(0x10, 2, 1), op(0x10, 2, 0)]),
      ).toThrow(/not strictly ascending/);
    });

    it("throws when an entity is outside the chunk range", () => {
      expect(() => verifyChunkEvents(rangeMeta(0x10, 0x20), [op(0x30, 0, 0)])).toThrow(/outside/);
    });

    it("throws when a chunk MIXES logs and entities", () => {
      // Provenance differs: a log is checkable against an archive node, an
      // entity is someone's derivation. They must not share a stream.
      expect(() => verifyChunkEvents(rangeMeta(0x10, 0x20), [ev(0x10), op(0x11, 0, 0)])).toThrow(
        /mixes log and entity records/,
      );
    });
  });

  describe("field set (with expectations)", () => {
    const meta = rangeMeta(0x10, 0x20);
    const hash = `0x${"ab".repeat(32)}`;
    const withHash = (block: number): CanonicalEvent => ({ ...ev(block), transactionHash: hash });

    it("passes base-only logs when nothing extra is declared", () => {
      expect(() => verifyChunkEvents(meta, [ev(0x10)], {})).not.toThrow();
    });

    it("passes logs carrying a declared transactionHash", () => {
      expect(() =>
        verifyChunkEvents(meta, [withHash(0x10), withHash(0x11)], {
          extraLogFields: ["transactionHash"],
        }),
      ).not.toThrow();
    });

    it("throws when a declared field is missing from one record", () => {
      expect(() =>
        verifyChunkEvents(meta, [withHash(0x10), ev(0x11)], {
          extraLogFields: ["transactionHash"],
        }),
      ).toThrow(CanonicalFormError);
    });

    it("throws on an undeclared extra field", () => {
      expect(() => verifyChunkEvents(meta, [withHash(0x10)], {})).toThrow(/has fields/);
    });

    it("throws when fields are out of order", () => {
      const { contractAddress, ...rest } = ev(0x10);
      const reordered = { ...rest, contractAddress } as CanonicalEvent;
      expect(() => verifyChunkEvents(meta, [reordered], {})).toThrow(/has fields/);
    });

    it("throws on a malformed transactionHash", () => {
      const bad = { ...ev(0x10), transactionHash: "0xABC" };
      expect(() =>
        verifyChunkEvents(meta, [bad], { extraLogFields: ["transactionHash"] }),
      ).toThrow(/malformed transactionHash/);
    });

    it("skips the field-set check without expectations", () => {
      expect(() => verifyChunkEvents(meta, [withHash(0x10)])).not.toThrow();
    });
  });

  it("throws when an event is at/above toBlock (exclusive end)", () => {
    expect(() => verifyChunkEvents(rangeMeta(0x10, 0x20), [ev(0x20)])).toThrow(/outside/);
  });

  it("throws when blocks are not ascending", () => {
    expect(() => verifyChunkEvents(rangeMeta(0x10, 0x20), [ev(0x12), ev(0x11)])).toThrow(
      /strictly ascending/,
    );
  });

  it("throws on a duplicate (blockNumber, logIndex)", () => {
    expect(() =>
      verifyChunkEvents(rangeMeta(0x10, 0x20), [ev(0x12, 3), ev(0x12, 3)]),
    ).toThrow(CanonicalFormError);
  });

  describe("log byte fields (SPEC §3.3 rules 1-2)", () => {
    const meta = rangeMeta(0x0, 0x20);
    const OTHER = `0x${"cd".repeat(32)}` as Hex;
    const with_ = (patch: Record<string, unknown>) => ({ ...ev(0x10), ...patch }) as never;
    // Assert the type AND the reason: a plain Error with the same text must fail.
    const rejects = (log: never, reason: RegExp) => {
      let thrown: unknown;
      try {
        verifyChunkEvents(meta, [log]);
      } catch (e) {
        thrown = e;
      }
      expect(thrown).toBeInstanceOf(CanonicalFormError);
      expect((thrown as Error).message).toMatch(reason);
    };

    it("passes a well-formed log with indexed args and data", () => {
      const log = with_({ topics: [TOPIC, OTHER, OTHER, OTHER], data: "0x00ff" });
      expect(() => verifyChunkEvents(meta, [log])).not.toThrow();
    });

    it("throws when eventTopic differs from topics[0]", () => {
      rejects(with_({ eventTopic: OTHER }), /eventTopic .* does not equal topics\[0\]/);
    });

    it.each([
      ["upper-case", `0x${"AB".repeat(20)}`],
      ["short", "0xabc"],
      ["unprefixed", "ab".repeat(20)],
    ])("throws on a %s contractAddress", (_, value) => {
      rejects(with_({ contractAddress: value }), /contractAddress .* is not a lower-case 20-byte/);
    });

    it.each([
      ["no topics", []],
      ["five topics", [TOPIC, OTHER, OTHER, OTHER, OTHER]],
      ["a non-array", TOPIC],
    ])("throws on %s", (_, topics) => {
      rejects(with_({ topics }), /topics must be an array of 1 to 4/);
    });

    it.each([
      ["an upper-case", `0x${"DE".repeat(32)}`],
      ["a short", "0xdef"],
    ])("throws on %s topic", (_, t) => {
      rejects(with_({ eventTopic: TOPIC, topics: [TOPIC, t] }), /topic .* is not a lower-case 32-byte/);
    });

    it("throws on an upper-case topics[0] even when eventTopic matches it", () => {
      const up = `0x${"DE".repeat(32)}`;
      rejects(with_({ eventTopic: up, topics: [up] }), /topic .* is not a lower-case 32-byte/);
    });

    it.each([
      ["an odd number of hex digits", "0xabc"],
      ["upper-case", "0xAB"],
      ["no prefix", "ab"],
    ])("throws on data with %s", (_, data) => {
      rejects(with_({ data }), /data is not lower-case 0x-hex/);
    });

    it("does not apply log checks to entity records", () => {
      const op = { entity: "railgun-operation", blockNumber: "0x10", transactionIndex: "0x0", opIndex: "0x0" };
      expect(() => verifyChunkEvents(meta, [op as never])).not.toThrow();
    });
  });

  describe("quantities", () => {
    const meta = rangeMeta(0x0, 0x20);
    const withField = (field: string, value: unknown) => ({ ...ev(0x10), [field]: value }) as never;

    // BigInt accepts every one of these, so before the format check they passed
    // the range and ordering checks and reached the consumer.
    it.each([
      ["a decimal string", "16"],
      ["an empty string", ""],
      ["a JSON number", 16],
      ["a leading zero", "0x010"],
      ["upper-case hex", "0x1A"],
    ])("throws on a blockNumber given as %s", (_, value) => {
      expect(() => verifyChunkEvents(meta, [withField("blockNumber", value)])).toThrow(
        /blockNumber .* is not a minimal lower-case 0x-hex quantity/,
      );
    });

    it.each([
      ["a decimal string", "3"],
      ["an empty string", ""],
      ["a JSON number", 1e300],
      ["a leading zero", "0x00"],
      ["non-hex text", "zz"],
    ])("throws on a logIndex given as %s", (_, value) => {
      expect(() => verifyChunkEvents(meta, [withField("logIndex", value)])).toThrow(
        /logIndex .* is not a minimal lower-case 0x-hex quantity/,
      );
    });

    it("throws CanonicalFormError, not SyntaxError, on non-hex text", () => {
      expect(() => verifyChunkEvents(meta, [withField("blockNumber", "zz")])).toThrow(CanonicalFormError);
    });

    it("throws on a logIndex past Number.MAX_SAFE_INTEGER", () => {
      const value = `0x${(BigInt(Number.MAX_SAFE_INTEGER) + 1n).toString(16)}`;
      expect(() => verifyChunkEvents(meta, [withField("logIndex", value)])).toThrow(
        /logIndex .* is past Number.MAX_SAFE_INTEGER/,
      );
    });

    it("passes a logIndex at Number.MAX_SAFE_INTEGER", () => {
      const value = `0x${Number.MAX_SAFE_INTEGER.toString(16)}`;
      expect(() => verifyChunkEvents(meta, [withField("logIndex", value)])).not.toThrow();
    });

    it("passes a blockNumber past Number.MAX_SAFE_INTEGER", () => {
      // Block numbers stay bigints; only the in-block positions must fit a number.
      const block = `0x${(BigInt(Number.MAX_SAFE_INTEGER) + 1n).toString(16)}`;
      const wide = { ...rangeMeta(0, 0), toBlock: `0x${"f".repeat(20)}` } as ChunkMeta;
      expect(() => verifyChunkEvents(wide, [withField("blockNumber", block)])).not.toThrow();
    });

    it("throws on a malformed entity opIndex", () => {
      const op = {
        entity: "railgun-operation",
        blockNumber: "0x10",
        transactionIndex: "0x0",
        opIndex: "1",
      } as never;
      expect(() => verifyChunkEvents(meta, [op])).toThrow(/opIndex "1" is not a minimal/);
    });
  });
});
