# Parameterized CMR Concurrency Quota

CMR concurrency limits are configured through a single mission-agnostic parameter, `concurrency_quota` (with optional `HLS_CONCURRENCY_QUOTA` environment fallback).

- **Default:** `DEFAULT_CONCURRENCY_QUOTA = 30` (conservative baseline for standard accounts).
- **Override:** Pass `concurrency_quota=<N>` to `HLS_CMR_query()` or `HLS2Connection.search()`, or set `HLS_CONCURRENCY_QUOTA=<N>` for multi-process workloads.
- **Cross-process gate:** `_CrossProcessConcurrencyGate` leases up to `concurrency_quota` file slots under `<cache_directory>/.cmr_slots/` with owner-token release checks, dead-PID/TTL eviction, and jittered backoff.
- **Strict fail-fast mode:** Set `strict=True` on `_CrossProcessConcurrencyGate` (or `HLS_CROSS_PROCESS_GATE_STRICT=true`) to raise `TimeoutError` instead of falling back to warning-plus-backoff when all slots remain occupied.
- **Lock hardening:** `_FileLock` supports `strict=True` (`HLS_LOCK_STRICT`), configurable timeouts (`HLS_LOCK_TIMEOUT_SECONDS`), stale TTLs (`HLS_STALE_LOCK_SECONDS`), and owner-token cleanup.
- **Client-Id attribution:** `DEFAULT_CLIENT_ID = "hls-client"` is used by default; downstream pipelines (such as ECOv003 PGEs) should pass an explicit `client_id` for mission-level telemetry attribution.
