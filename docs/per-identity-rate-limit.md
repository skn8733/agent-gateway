# Per-Identity Rate Limit Design Notes

## Goal

Add a simple per-identity limit on proxied data so one agent identity cannot
consume unbounded bandwidth through the gateway.

## Context

- Identity is already derived from the client certificate UTF8String extension
  and used by policy authorization.
- Proxied data is raw tunnel bytes in both directions.
- Enforcement must happen in the gateway data path after policy allow and before
  bytes are forwarded.

## Design Choice

Use an in-memory token bucket per identity:

- Key: identity string (for example, `agent-alpha`).
- Refill rate: configured `identity_bytes_per_second`.
- Capacity: configured `identity_burst_bytes` (defaults to refill rate).
- Consumption: every forwarded chunk deducts `chunk_len` tokens.
- Exhausted bucket behavior: wait (backpressure) until enough tokens refill.

## Why This Design

- Minimal dependencies and small code surface.
- Predictable behavior with no database or distributed coordination.
- Fits the existing architecture where gateway instances enforce policy locally.
- Backpressure is safer than forced disconnects for transient spikes.

## Scope and Non-Goals

- Scope: single-process limiter, shared across all tunnels in that process.
- Non-goal: global multi-instance rate coordination.
- Non-goal: per-destination or per-direction quotas.

## Implementation Summary

1. Added `src/rate_limit.rs`:
   - `IdentityRateLimit` config object.
   - `IdentityRateLimiter` with `Mutex<HashMap<String, BucketState>>`.
   - `consume(identity, bytes)` that refills tokens and sleeps when needed.
2. Extended config:
   - New optional `[rate_limit]` section in TOML.
   - Validation for positive values.
3. Wired runtime:
   - `main` constructs limiter from config and injects into proxy service.
4. Tunnel enforcement:
   - Replaced `copy_bidirectional` with two explicit copy loops.
   - Each loop reads chunk, rate-checks, then writes chunk.
   - Shared limiter enforces aggregate budget across both directions.
5. Documentation:
   - Updated `README.md` and `config.example.toml`.

## Operational Notes

- Memory usage grows with number of seen identities (one bucket per identity).
- Buckets currently persist for process lifetime.
- Disabling rate limit is done by omitting `[rate_limit]`.
