# Agent Guide — laravelv/fuse

Standalone Fuse circuit-breaker core (no framework imports).

- `fuse.v` mirrors `framework/fuse.v` byte-for-byte apart from the module line
  (`module fuse` vs `module laravel`). The framework file is canonical: edit it
  and sync the mirror, never fork behavior here. The package CI's
  `conformance` job diffs the two.
- Queue middleware, Redis store, commands and the status page live in
  `framework/fuse_laravel.v`, `framework/fuse_commands.v` and
  `framework/fuse_status.v`; they cannot live here without importing `laravel`.
- `MemoryStore` is single-process and non-atomic. The framework's `RedisFuseStore`
  is the production store; `FileFuseStore` covers one host sharing a
  filesystem and is documented as non-atomic.
- Verify: `v fmt -l . && v vet . && v test .` (stock V 0.5.3 loop before push).
