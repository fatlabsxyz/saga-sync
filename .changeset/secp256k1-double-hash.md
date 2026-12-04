---
"@saga-sync/core": patch
---

Make the secp256k1 pre-hash explicit. Signatures have always covered `sha256(sha256(index.json))`: the core hashed once and `@noble/curves` 2.x hashed again by default, while SPEC §9.1 said a single sha256. The spec now describes the double hash, `prehashForEcdsa` returns it, and the algorithm passes `prehash: false` to noble, so a library default can no longer change what a signature covers. Signatures are byte-for-byte unchanged. If you called `prehashForEcdsa` and passed its result to noble with the default `prehash`, pass `prehash: false` now.
