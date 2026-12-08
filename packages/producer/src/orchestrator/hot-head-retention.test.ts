import { describe, it, expect, beforeEach, afterEach } from "vitest";
import { mkdtempSync, rmSync, readdirSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { CanonicalRecord } from "@saga-sync/core";
import { DiskStore } from "@saga-sync/core/node";
import { Manifest } from "@saga-sync/core";
import type { ScraperSource } from "../sources/index.js";
import type { ScraperTarget } from "../scraper/config.js";
import { ChunkArchive } from "../chunk-builder/archive.js";
import { processProtocol, sweepSupersededHotHeads } from "./cli.js";

// A superseded hot-head file must outlive the run that supersedes it: readers
// may hold the previous manifest (CDN max-age, client manifestTtlMs) and fetch
// the file it names. It is deleted by the NEXT run's sweep instead.

const PID = "p-1";
const protocol = { fromBlock: "0x1" } as unknown as ScraperTarget;
const emptySource: ScraperSource = {
  kind: "fake",
  async *fetch(): AsyncGenerator<CanonicalRecord> {},
  latestCoveredBlock: async () => 0n,
};

describe("hot-head retention across runs", () => {
  let dir: string;
  let store: DiskStore;
  beforeEach(() => {
    dir = mkdtempSync(join(tmpdir(), "hot-retention-test-"));
    store = new DiskStore(dir);
  });
  afterEach(() => rmSync(dir, { recursive: true, force: true }));

  const hotFiles = (): string[] =>
    readdirSync(dir).filter((f) => f.endsWith(".hot.jsonl.gz")).sort();

  // One orchestrator run of PID up to `tip`, as main() does it: load the
  // published manifest, process, flush. Returns the new live hot-head file.
  async function run(tip: bigint): Promise<string> {
    const manifest = await Manifest.load(store);
    const archive = new ChunkArchive(store);
    const result = await processProtocol({
      source: emptySource,
      protocolId: PID,
      protocol,
      archive,
      manifest,
      tip,
      batchSize: 0x100n,
      sizeLimit: 1_000_000,
    });
    await manifest.flush();
    return result.finalHotHead!.file;
  }

  it("keeps the superseded hot head through its run and sweeps it on the next", async () => {
    const h1 = await run(0x10n);
    const h2 = await run(0x20n);
    // Run 2 superseded h1 but must not delete it: run-1 manifests are still out there.
    expect(hotFiles()).toEqual([h1, h2].sort());

    const h3 = await run(0x30n);
    // Run 3 sweeps h1; h2 (superseded by run 3 itself) is kept for the same reason.
    expect(hotFiles()).toEqual([h2, h3].sort());
  });

  it("leaves a stale hot head's file for the next run, clearing only the manifest entry", async () => {
    const archive = new ChunkArchive(store);
    const manifest = await Manifest.load(store);
    // Post-crash state: sealed [0x1,0x20) already covers the hot head [0x1,0x10).
    await manifest.appendChunk(PID, await archive.seal(PID, [], { from: 0x1n, to: 0x20n }));
    const stale = await archive.writeHotHead(PID, [], { from: 0x1n, to: 0x10n });
    await manifest.setHotHead(PID, stale);
    await manifest.flush();

    const h1 = await run(0x30n);
    expect(hotFiles()).toEqual([stale.file, h1].sort());

    await run(0x40n);
    expect(hotFiles()).not.toContain(stale.file);
  });

  it("sweeps only this protocol's unreferenced hot files", async () => {
    const archive = new ChunkArchive(store);
    const manifest = await Manifest.load(store);
    const live = await archive.writeHotHead(PID, [], { from: 0x1n, to: 0x10n });
    await manifest.setHotHead(PID, live);
    const orphan = await archive.writeHotHead(PID, [], { from: 0x1n, to: 0x8n });
    // "p-10" shares the "p-1" prefix; its files are not ours to delete.
    const other = await archive.writeHotHead("p-10", [], { from: 0x1n, to: 0x8n });
    const sealed = await archive.seal(PID, [], { from: 0x1n, to: 0x2n });

    const swept = await sweepSupersededHotHeads(archive, manifest, PID);

    expect(swept).toEqual([orphan.file]);
    const chunkFiles = readdirSync(dir).filter((f) => f.endsWith(".jsonl.gz"));
    expect(chunkFiles.sort()).toEqual([live.file, other.file, sealed.file].sort());
  });
});
