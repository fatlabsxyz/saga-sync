---
"@saga-sync/producer": patch
---

The orchestrator no longer deletes a superseded hot-head file in the run that supersedes it.

Before, the old hot file was deleted right after `setHotHead`, while the published manifest (throttled, flushed at the end of the run) and every cached copy of it (CDN `max-age=30`, client `manifestTtlMs`) still pointed at it. Any client streaming in that window failed with `ChunkNotFoundError`, on every run. Now each run starts by sweeping the protocol's hot-head files the published manifest does not reference (superseded by an earlier run, or orphaned by a crash), so a file outlives its last reference by a full run interval. A stale hot head is likewise only cleared from the manifest, its file swept next run. SPEC §6.4 states the rule.
