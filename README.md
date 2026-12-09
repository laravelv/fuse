# laravelv/fuse

[![CI](https://github.com/laravelv/fuse/actions/workflows/ci.yml/badge.svg)](https://github.com/laravelv/fuse/actions/workflows/ci.yml) [![Version](https://img.shields.io/github/v/tag/laravelv/fuse)](https://github.com/laravelv/fuse/releases)

Circuit breaker for Laravel V queue jobs, ported from
[harris21/laravel-fuse](https://github.com/harris21/laravel-fuse) (PHP) and its
[Go port](https://github.com/harris21/laravel-fuse-go).

Protect queue workers from cascading failures when an external service goes
down: after enough failures the circuit opens and jobs are released back onto
the queue in milliseconds instead of each burning a full timeout. A single
probe tests recovery, and a success closes the circuit.

## Features

- Three states: `closed`, `open`, `half_open`.
- Tumbling failure windows with configurable size and minimum requests.
- Failure classification: 429/401/403 do not trip the circuit.
- Peak-hours thresholds (with midnight-crossing windows).
- Single-probe recovery by default; `OldestJobProbe` keeps the oldest held job
  as the probe.
- Per-service circuits, events on transitions, a runtime kill switch.
- Memory store for one process; the framework adds Redis and file stores for
  workers.

## Install

```sh
mkdir -p .vmodules/laravelv
git clone https://github.com/laravelv/fuse .vmodules/laravelv/fuse
git clone https://github.com/laravelv/framework .vmodules/laravelv/laravel
```

The Laravel V framework carries the queue middleware, CLI commands and status
page (`import laravelv.laravel`); this package is the standalone breaker core.

## Use

```v
import laravelv.fuse

mut cfg := fuse.load_config_from_env()
cfg.services['stripe'] = fuse.ServiceConfig{
    threshold: 50
    timeout_seconds: 30
    min_requests: 5
}
store := fuse.new_memory_store()
f := fuse.new_fuse(cfg, store) or { panic(err) }
breaker := f.breaker('stripe')

open := breaker.is_open() or { false }
if !open {
    // call the service
    breaker.record_success() or {}
}
```

In a Laravel V app, bind `laravel.Fuse` in a provider and attach
`laravel.FuseMiddleware` to a durable queue job:

```v
mut mw := []laravel.JobMiddleware{}
mw << laravel.FuseMiddleware{ service: 'stripe' }
reg.register_with_middleware('charge', charge_handler, mw)
```

## Configuration

| Setting | Default | Environment |
| --- | --- | --- |
| `enabled` | `true` | `FUSE_ENABLED` |
| `default_threshold` | 50% | |
| `default_timeout` | 60s | |
| `default_min_requests` | 10 | |
| `default_release` | 10s | |
| `default_probe_lock_ttl` | 65s | |
| `default_window` | 60s | |
| `cache_prefix` | `fuse` | `FUSE_CACHE_PREFIX` |
| `timezone` | server time | `FUSE_TIMEZONE` |
| `status_page.enabled` | `false` | `FUSE_STATUS_PAGE_ENABLED` |
| `status_page.prefix` | `fuse` | `FUSE_STATUS_PAGE_PREFIX` |

A `{prefix}:enabled` cache entry overrides `enabled` at runtime.

## Differences from the Go port

- Response status travels on `fuse.HttpError` (V errors are values); classifiers
  read it from `FailureInfo`.
- Recovery strategies split into `RecoveryStrategy` and
  `JobAwareRecoveryStrategy`, as in Go and Rust; a strategy that implements
  only the first still gets single-probe admission.
- The in-memory queue has no delay, so a held job stays queued for the next
  `work()` call. Use a durable queue for release delays.
- Config uses V structs and `FUSE_*` environment variables instead of
  `config/fuse.php`; there are no PHP attributes, so middleware is registered
  per job name.
- A panicking job cannot be classified as a failure: V has no recover. The
  process stops, as it would without Fuse.
- Cache errors while admitting a job are not logged (there is no logger on the
  middleware); the job is held for its release delay.

## License

MIT — see [LICENSE](LICENSE).
