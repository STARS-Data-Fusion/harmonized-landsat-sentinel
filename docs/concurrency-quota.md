# Parameterized CMR Concurrency Quota

CMR concurrency limits are configured through a single mission-agnostic parameter, `concurrency_quota` (with optional `HLS_CONCURRENCY_QUOTA` environment fallback).

- **Default:** `DEFAULT_CONCURRENCY_QUOTA = 30` (conservative baseline for standard accounts).
- **Override:** Pass `concurrency_quota=<N>` to `HLS_CMR_query()` or set `HLS_CONCURRENCY_QUOTA=<N>` for multi-process workloads.
- **Cross-process gate:** `_CrossProcessConcurrencyGate` leases up to `concurrency_quota` file slots under `<cache_directory>/.cmr_slots/` with stale-lease eviction and jittered backoff.
