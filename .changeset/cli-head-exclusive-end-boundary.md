---
"@saga-sync/client": patch
---

Fix the `head --since-block` boundary: `Manifest.lastCoveredBlock` is the **exclusive** coverage end (SPEC §5), so blocks beyond `N` are covered iff `end > N + 1`. The check compared `end > N`, which reported "new data beyond" the actual last covered block forever — an operator passing the block they had fully processed (read inclusively) was told the publisher had nothing new.

Human `head` output now prints the highest block that actually holds data (`last covered block: 0x17 (coverage end 0x18, exclusive)`) and the `protocols` table renders coverage in half-open notation `[first,end)`. The JSON `lastCoveredBlock` key is unchanged (still the exclusive end).
