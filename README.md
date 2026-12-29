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

This prototype grants permission only. It does not call a provider, verify delivery or recover a lost response. Use a stable key scoped to one tenant, operation and destination. Identical requests need identical bytes. Use synthetic data for experiments because the ledger stores raw payloads. Use a local disk and keep the database intact. Lock timeouts propagate to the caller.
