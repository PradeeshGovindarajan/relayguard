# RelayGuard

A SQLite reservation ledger for Python workers that share a database and need to avoid dispatching the same action twice.

**What happens when the worker dies just before it calls an API?** Its reservation survives. The next worker gets `reconcile` and must check the outcome before taking action.

## Try it

Python 3.11+ and the standard library are enough. From this directory run:

```sh
python -m unittest -v
```

| Test | Observed locally |
| --- | --- |
| 64 attempts through eight threads, same key and payload | 1 dispatch permission, 63 reconciliation decisions |
| Different payload, same key | ValueError |
| Child exits immediately after reserving | Next caller gets reconcile |

## Why this works

SQLite enforces a unique key across connections. The winning insert commits before the function returns. Other callers check the stored bytes, so accidental key reuse cannot silently change an action.

## Limits

The reservation ledger alone grants permission only. The optional execution layer below calls a user-supplied adapter and records outcomes. Use a stable key scoped to one tenant, operation and destination. Identical requests need identical bytes. Use synthetic data for experiments because the ledger stores raw payloads. Use a local disk and keep the database intact. Lock timeouts propagate to the caller.

## Local execution experiment

Run `python -m unittest -v` and `python -m benchmarks.reserve` from the repository root. No provider credentials are required. The HTTP test runs on loopback.

The execution adapter receives a stable key, immutable payload and timeout in seconds. It must enforce the timeout, avoid internal retries and return True only for a verified effect or False only for definitive rejection. Raise TimeoutError for a missing response. Other exceptions are recorded as uncertain and re-raised.

A duplicate returns RECONCILE. Inspect status before acting. A missing receipt may mean a worker is still running or crashed at any point after reservation. Stop and drain workers, independently verify the outcome and record an evidence reference with resolve. If verification is impossible, leave the action unresolved. This prototype cannot enforce operator access or worker quiescence.

The default retry window is zero. Opt in only with a provider guarantee covering both attempts, the same key scope, payload and a safety margin for scheduling and transport delays. The monotonic time check is a local estimate, not a hard remote deadline. A second rejection after a timeout leaves the first effect uncertain. Do not use this experiment for live payments.

The benchmark measures sequential local SQLite calls including connection setup, after one warmup. It measures neither remote latency nor throughput under contention.
