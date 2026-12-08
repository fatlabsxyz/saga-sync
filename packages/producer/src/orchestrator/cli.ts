#!/usr/bin/env node
import { parseArgs } from "node:util";
import {
  mkdirSync,
  openSync,
  writeFileSync,
  closeSync,
  unlinkSync,
  readFileSync,
  realpathSync,
} from "node:fs";
import { resolve, join } from "node:path";
import { fileURLToPath } from "node:url";
import { numberToHex } from "viem";
import type { PublicClient } from "viem";
import { finalizedBlock, assertChainId, createRpcClient } from "../scraper/cli.js";
import { createSource } from "../sources/index.js";
import type { ScraperSource } from "../sources/index.js";
import { loadAllProtocols } from "../scraper/config.js";
import type { ScraperTarget } from "../scraper/config.js";
import { createStore, parseStoreTarget } from "../storage/index.js";
import { Manifest } from "@saga-sync/core";
import { signersFromEnv } from "@saga-sync/core";
// Registers secp256k1 so MANIFEST_SIGNING_KEY_SECP256K1 is honoured.
import "@saga-sync/core/secp256k1";
import type { ChunkMeta } from "@saga-sync/core";
import { ChunkArchive } from "../chunk-builder/archive.js";
import { runProtocolOnce } from "./pipeline.js";

const DEFAULT_WINDOW = 2000;
const DEFAULT_CONFIRMATIONS = 12n;
const DEFAULT_SIZE_LIMIT = 10 * 1024 * 1024;
const DEFAULT_BATCH_SIZE = 100_000n;
const DEFAULT_CONCURRENCY = 4;

const USAGE = `orchestrator — run scrape→chunk in batches for every protocol

Usage:
  orchestrator --config <path> --rpc <url> --output-dir <path> [options]

Required:
  --config <path>        scraper config JSON (all protocols read)
  --rpc <url>            Ethereum JSON-RPC URL (single chain per run)
  --output-dir <path>    chunks + index.json directory

Options:
  --lock-dir <path>      directory for .orchestrator.lock; default = output-dir
  --protocol-id <id>     restrict to one protocol (backfills / ad-hoc runs)
  --batch-size <n>       blocks per batch (default 100000). Smaller batches
                         bound the crash blast radius; larger batches reduce
                         hot-head rewrite overhead.
  --confirmations <n>    fallback reorg buffer when "finalized" tag is unsupported
                         (default 12)
  --concurrency <n>      protocols scraped in parallel (default 4). Raise together
                         with Cloud Run --memory; mind the RPC provider's rate limit.
  --window <n>           scraper window size in blocks (default 2000)
  --size-limit <n>       chunk size cap in bytes if config does not specify it
                         (default 10485760 = 10 MiB)
  --dry-run              compute what would run, don't touch disk
  --help
`;

function fail(msg: string): never {
  process.stderr.write(`orchestrator: ${msg}\n`);
  process.exit(1);
}

function parseCliArgs() {
  const { values } = parseArgs({
    options: {
      config: { type: "string" },
      rpc: { type: "string" },
      "output-dir": { type: "string" },
      "lock-dir": { type: "string" },
      "protocol-id": { type: "string" },
      "batch-size": { type: "string" },
      confirmations: { type: "string" },
      concurrency: { type: "string" },
      window: { type: "string" },
      "size-limit": { type: "string" },
      "dry-run": { type: "boolean", default: false },
      help: { type: "boolean", default: false },
    },
  });

  if (values.help) {
    process.stdout.write(USAGE);
    process.exit(0);
  }

  const need = (name: "config" | "rpc" | "output-dir"): string => {
    const v = values[name];
    if (!v) fail(`missing required --${name}\n\n${USAGE}`);
    return v;
  };

  const batchSize = values["batch-size"] ? BigInt(values["batch-size"]) : DEFAULT_BATCH_SIZE;
  if (batchSize <= 0n) fail(`--batch-size must be positive; got ${values["batch-size"]}`);

  const concurrency = values.concurrency ? Number(values.concurrency) : DEFAULT_CONCURRENCY;
  if (!Number.isInteger(concurrency) || concurrency < 1) {
    fail(`--concurrency must be a positive integer; got ${values.concurrency}`);
  }

  return {
    configPath: resolve(need("config")),
    rpc: need("rpc"),
    output: need("output-dir"), // raw — may be a local dir or a gs:// target
    lockDir: values["lock-dir"] ? resolve(values["lock-dir"]) : undefined,
    protocolId: values["protocol-id"],
    batchSize,
    confirmations: values.confirmations ? BigInt(values.confirmations) : DEFAULT_CONFIRMATIONS,
    concurrency,
    window: values.window ? Number(values.window) : DEFAULT_WINDOW,
    sizeLimit: values["size-limit"] ? Number(values["size-limit"]) : DEFAULT_SIZE_LIMIT,
    dryRun: values["dry-run"] ?? false,
  };
}

// Atomic lock acquisition with stale-pid recovery. Returns true if we got the
// lock, false if another live process already holds it. Disk-only by design —
// the lock is a local single-machine coordination primitive, not object storage.
export function acquireLock(path: string): boolean {
  for (let attempt = 0; attempt < 3; attempt++) {
    try {
      const fd = openSync(path, "wx");
      writeFileSync(fd, String(process.pid), "utf8");
      closeSync(fd);
      const cleanup = (): void => {
        try {
          unlinkSync(path);
        } catch {
          /* already gone */
        }
      };
      process.on("exit", cleanup);
      process.on("SIGINT", () => {
        cleanup();
        process.exit(130);
      });
      process.on("SIGTERM", () => {
        cleanup();
        process.exit(143);
      });
      return true;
    } catch (err) {
      const code = (err as NodeJS.ErrnoException).code;
      if (code !== "EEXIST") throw err;

      let stalePid: number;
      try {
        stalePid = parseInt(readFileSync(path, "utf8").trim(), 10);
      } catch {
        continue;
      }
      if (!Number.isFinite(stalePid) || stalePid <= 0) {
        try {
          unlinkSync(path);
        } catch {
          /* race with another recovery */
        }
        continue;
      }
      try {
        process.kill(stalePid, 0);
        return false; // owner alive
      } catch (e) {
        const ec = (e as NodeJS.ErrnoException).code;
        if (ec === "ESRCH") {
          try {
            unlinkSync(path);
          } catch {
            /* race */
          }
          continue;
        }
        return false; // EPERM: exists but unsignalable — treat as alive
      }
    }
  }
  return false;
}

// Delete the protocol's hot-head files that the manifest, as loaded at the
// start of this run, does not reference: heads superseded by an EARLIER run
// (and orphans of a crashed one). A superseded head is never deleted in the run
// that supersedes it: readers can hold the previous manifest — the CDN caches
// index.json (max-age=30) and clients may cache it too (manifestTtlMs) — and
// that manifest still names the old file. Deleting it there would turn their
// stream into a ChunkNotFoundError. Waiting a full run interval (daily) gives
// every cached copy time to expire. Call before this protocol's entry changes
// in this run. Returns the deleted file names.
async function sweepSupersededHotHeads(
  archive: ChunkArchive,
  manifest: Manifest,
  protocolId: string,
): Promise<string[]> {
  const live = manifest.hotHead(protocolId)?.file;
  const orphans = (await archive.listHotFiles(protocolId)).filter((f) => f !== live);
  for (const file of orphans) await archive.deleteFile(file);
  return orphans;
}

// Process one protocol: sweep hot heads superseded by earlier runs, clear any
// stale hot head, loop in batches, persist the final trailing accumulator as
// the new hot head.
async function processProtocol(args: {
  source: ScraperSource;
  protocolId: string;
  protocol: ScraperTarget;
  archive: ChunkArchive;
  manifest: Manifest;
  tip: bigint;
  batchSize: bigint;
  sizeLimit: number;
}): Promise<{ ranBatches: number; sealedChunks: number; finalHotHead: ChunkMeta | null }> {
  const { manifest, archive, protocolId, protocol, tip, batchSize } = args;

  // 0. Reclaim hot-head files earlier runs superseded (see the helper for why
  // this run's own superseded files are left for the next run).
  const swept = await sweepSupersededHotHeads(archive, manifest, protocolId);
  if (swept.length > 0) {
    process.stderr.write(
      `orchestrator: ${protocolId} — swept ${swept.length} superseded hot head file(s)\n`,
    );
  }

  // 1. Resolve where to start. Take the max() of the hot head's toBlock and the
  // last sealed chunk's toBlock — robust to a crash-post-seal-pre-clear state.
  const sealedChunks = manifest.sealedChunks(protocolId);
  const lastSealedChunk = sealedChunks.length > 0 ? sealedChunks[sealedChunks.length - 1] : undefined;
  const lastSealed = lastSealedChunk ? BigInt(lastSealedChunk.toBlock) : null;

  const recordedHot = manifest.hotHead(protocolId);
  const recordedHotTo = recordedHot ? BigInt(recordedHot.toBlock) : null;

  // Stale hot head: its toBlock is no further forward than what's already
  // sealed. Clear it from the manifest; the file is left for the next run's
  // sweep, since readers of the published manifest may still fetch it.
  let validHot = recordedHot;
  if (recordedHot && lastSealed !== null && recordedHotTo !== null && recordedHotTo <= lastSealed) {
    process.stderr.write(
      `orchestrator: ${protocolId} — stale hot head (toBlock ${recordedHot.toBlock} <= sealed ${numberToHex(lastSealed)}); cleaning up\n`,
    );
    await manifest.clearHotHead(protocolId);
    validHot = undefined;
  }

  const startBlock =
    validHot && recordedHotTo !== null
      ? recordedHotTo
      : lastSealed !== null
        ? lastSealed
        : BigInt(protocol.fromBlock);

  if (startBlock > tip) {
    return { ranBatches: 0, sealedChunks: 0, finalHotHead: null };
  }

  // 2. Load the prior hot head's events — the seed for the first batch.
  let trailing: { events: Awaited<ReturnType<ChunkArchive["readEvents"]>>; fromBlock: bigint } | undefined;
  if (validHot) {
    trailing = {
      events: await archive.readEvents(validHot),
      fromBlock: BigInt(validHot.fromBlock),
    };
  }
  const sizeLimit = protocol.maxSizeBytes ?? args.sizeLimit;

  // 3. Batch loop. Each batch's trailing carries into the next as the seed.
  let batchStart = startBlock;
  let totalSealed = 0;
  let ranBatches = 0;
  while (batchStart <= tip) {
    const candidate = batchStart + batchSize - 1n;
    const batchEnd = candidate > tip ? tip : candidate;

    const result = await runProtocolOnce({
      source: args.source,
      protocolId,
      fromBlock: batchStart,
      toBlock: batchEnd,
      sizeLimit,
      archive,
      manifest,
      ...(trailing && {
        hotHead: { events: trailing.events, fromBlock: trailing.fromBlock },
      }),
      trailingMode: "suspend",
    });
    totalSealed += result.sealed.length;
    trailing = result.trailing;
    batchStart = batchEnd + 1n;
    ranBatches += 1;
  }

  // 4. Persist the final trailing accumulator as the new hot head. Even when
  // events is empty the range advances, so the manifest must reflect it.
  let finalHotHead: ChunkMeta | null = null;
  if (trailing) {
    const trailingState = trailing;
    finalHotHead = await archive.writeHotHead(protocolId, trailingState.events, {
      from: trailingState.fromBlock,
      to: tip + 1n,
    });
    // The prior hot-head file is kept: the published manifest (and every
    // cached copy of it) still points there until this run's write lands and
    // the caches expire. The next run's sweep deletes it.
    await manifest.setHotHead(protocolId, finalHotHead);
  }

  return { ranBatches, sealedChunks: totalSealed, finalHotHead };
}

// Bounded worker pool: run `worker` over `items` with at most `concurrency`
// in flight. `concurrency` workers pull from a shared cursor until it drains,
// so a slow protocol never blocks others and no more than N run at once.
async function runPool<T>(
  items: T[],
  concurrency: number,
  worker: (item: T) => Promise<void>,
): Promise<void> {
  let cursor = 0;
  const runners = Array.from({ length: Math.min(concurrency, items.length) }, async () => {
    while (cursor < items.length) {
      const item = items[cursor++]!;
      await worker(item);
    }
  });
  await Promise.all(runners);
}

// Null when the stream may be extended under its configured extraLogFields: it
// has published nothing yet, or what it published was declared with the same
// set. Otherwise a message naming both sides.
export function extraLogFieldsMismatch(
  manifest: Manifest,
  protocolId: string,
  protocol: ScraperTarget,
): string | null {
  if (manifest.lastCoveredBlock(protocolId) === null) return null;
  const published = manifest.extraLogFields(protocolId) ?? [];
  const configured = protocol.extraLogFields ?? [];
  if (published.join(",") === configured.join(",")) return null;
  const show = (f: readonly string[]) => (f.length ? f.join(", ") : "none");
  return (
    `config asks for extraLogFields [${show(configured)}] but the stream was ` +
    `published with [${show(published)}]; a stream's record shape cannot change`
  );
}

async function main(): Promise<void> {
  const args = parseCliArgs();
  const storeConfig = parseStoreTarget(args.output);
  // The lockfile is filesystem-only. For a local output dir it lives there; for a
  // gs:// target there is no local dir, so default to the cwd (override with
  // --lock-dir). (On Cloud Run, single-execution scheduling is the real guard.)
  const lockDir =
    args.lockDir ?? (storeConfig.protocol === "disk" ? storeConfig.baseDir! : resolve("."));

  // Dry-run is read-only: don't create dirs or hold the lock.
  if (!args.dryRun) {
    mkdirSync(lockDir, { recursive: true });
    const lockPath = join(lockDir, ".orchestrator.lock");
    if (!acquireLock(lockPath)) {
      process.stderr.write(
        `orchestrator: another instance is running (lock ${lockPath}); exiting\n`,
      );
      return;
    }
  }

  const protocols = loadAllProtocols(args.configPath);
  const store = createStore({ ...storeConfig, dryRun: args.dryRun });
  const archive = new ChunkArchive(store);
  const manifest = await Manifest.load(store, undefined, { signers: signersFromEnv() });

  const client: PublicClient = createRpcClient(args.rpc);
  // The chain's finalized tip, resolved once for the run. Every source is bounded
  // by it — an rpc source because that IS its tip, a subsquid source because its
  // index runs ahead of finality and our sealed chunks are immutable.
  const finalizedTip =
    (await finalizedBlock(client)) ?? (await client.getBlockNumber()) - args.confirmations;

  const ids = args.protocolId
    ? args.protocolId in protocols
      ? [args.protocolId]
      : fail(`unknown --protocol-id "${args.protocolId}". Known: ${Object.keys(protocols).join(", ")}`)
    : Object.keys(protocols);

  // Process one protocol end-to-end, returning its outcome. Protocols are
  // independent (disjoint manifest keys + content-addressed chunk files) and the
  // manifest serializes its own writes, so these run concurrently. Failures are
  // isolated per protocol — one throw never aborts the others.
  const runOne = async (protocolId: string): Promise<"ran" | "skipped" | "failed"> => {
    const protocol = protocols[protocolId];
    if (!protocol) return "skipped";

    // The chain-id guard only means something for a source that talks to this
    // RPC. A mirrored index is pinned to its own chain by its endpoint.
    if (protocol.source.kind === "rpc") {
      try {
        await assertChainId(client, protocol.chainId);
      } catch (err) {
        process.stderr.write(`orchestrator: skipping ${protocolId} — ${(err as Error).message}\n`);
        return "skipped";
      }
    }

    let source: ScraperSource;
    let tip: bigint;
    try {
      source = createSource(protocol, { client, window: args.window, finalizedTip });
      // Per-source, not global: an index that lags the chain must not be asked
      // for blocks it has not reached, or it reports an empty range as truth.
      tip = await source.latestCoveredBlock();
    } catch (err) {
      process.stderr.write(
        `orchestrator: skipping ${protocolId} — source unavailable: ${(err as Error).message}\n`,
      );
      return "skipped";
    }

    const startFrom = manifest.lastCoveredBlock(protocolId) ?? BigInt(protocol.fromBlock);
    if (startFrom > tip) return "skipped";

    if (args.dryRun) {
      const batches = Math.ceil(Number((tip - startFrom + 1n) / args.batchSize)) || 1;
      process.stderr.write(
        `orchestrator: [dry-run] ${protocolId} would scan ` +
          `[${numberToHex(startFrom)}, ${numberToHex(tip)}] in ${batches} batch(es) ` +
          `via the ${source.kind} source\n`,
      );
      return "ran";
    }

    // The record shape is fixed for a stream's lifetime: extending a published
    // stream under a different extraLogFields would mix record shapes, which
    // clients reject. Changing it means retiring the stream (or a new prefix).
    const mismatch = extraLogFieldsMismatch(manifest, protocolId, protocol);
    if (mismatch) {
      process.stderr.write(`orchestrator: ${protocolId} failed — ${mismatch}\n`);
      return "failed";
    }

    try {
      await manifest.setProtocolMeta(protocolId, {
        protocol: protocol.protocol,
        protocolMetadata: protocol.protocolMetadata,
        chainId: protocol.chainId,
        trackedAddresses: protocol.trackedAddresses,
        trackedEventTopics: protocol.trackedEventTopics,
        extraLogFields: protocol.extraLogFields,
      });
      const result = await processProtocol({
        source,
        protocolId,
        protocol,
        archive,
        manifest,
        tip,
        batchSize: args.batchSize,
        sizeLimit: args.sizeLimit,
      });
      const hot = result.finalHotHead
        ? ` + hot head [${result.finalHotHead.fromBlock}, ${result.finalHotHead.toBlock})`
        : "";
      process.stderr.write(
        `orchestrator: ${protocolId} ran ${result.ranBatches} batch(es), ` +
          `sealed ${result.sealedChunks} chunk(s)${hot}\n`,
      );
      return "ran";
    } catch (err) {
      process.stderr.write(`orchestrator: ${protocolId} failed — ${(err as Error).message}\n`);
      return "failed";
    }
  };

  // Counter writes run in async continuations on a single thread, so the
  // increments never race even though the protocols run in parallel.
  let ran = 0;
  let skipped = 0;
  let failed = 0;
  await runPool(ids, args.concurrency, async (protocolId) => {
    const outcome = await runOne(protocolId);
    if (outcome === "ran") ran += 1;
    else if (outcome === "skipped") skipped += 1;
    else failed += 1;
  });

  // Flush the coalesced manifest writer: mutations only scheduled throttled
  // writes, so this guarantees the final state is durable before we exit.
  await manifest.flush();

  process.stderr.write(
    `orchestrator: ${ran} ran, ${skipped} skipped, ${failed} failed ` +
      `[finalized ${numberToHex(finalizedTip)}]` +
      (args.dryRun ? " (dry-run)\n" : "\n"),
  );
  if (failed > 0) process.exit(2);
}

function isMainModule(): boolean {
  try {
    return realpathSync(process.argv[1] ?? "") === realpathSync(fileURLToPath(import.meta.url));
  } catch {
    return false;
  }
}

if (isMainModule()) {
  main().catch((err: unknown) => {
    fail(err instanceof Error ? err.message : String(err));
  });
}

export { main, parseCliArgs, processProtocol, runPool, sweepSupersededHotHeads };
