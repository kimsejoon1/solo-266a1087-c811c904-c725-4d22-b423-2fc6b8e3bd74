# Release Clearance Service

FastAPI + SQLite service that gates releases: two gateways report per-minute
request and 5xx counts, and CI can only get a release credential once the last
**five complete minutes** are fully reported, contain traffic, and the
**combined** 5xx ratio across both gateways is within the configured limit.

## Rules implemented

- **Window** — on every application the service fixes the five most recent
  *complete* minutes (the current, partial minute is never counted). Late
  reports fill those same slots; waiting cannot slide the window.
- **Completeness** — every `(gateway, minute)` pair in the window must have a
  report, otherwise the application is refused (`missing_reports`).
- **Traffic** — the window must contain at least one request overall
  (`no_requests`).
- **Error budget** — `sum(5xx) / sum(requests)` across **both gateways**
  (aggregate, not per-gateway) must not exceed `MAX_ERROR_RATIO`
  (`error_ratio_exceeded`). Equality passes.
- **Waiting** — `wait_seconds` lets CI wait for late reports. A zero wait
  returns immediately with `deferred`; the wait is capped at `MAX_WAIT_SECONDS`
  and ends as `timeout` when the budget is exhausted.
  - Waiting runs on the event loop (see *Concurrency* below), so any number of
    applications can wait without blocking other requests.
  - The application's deadline is `arrival + wait_seconds`. The window is
    settled against reports **booked by that deadline**; a backfill that
    arrives later is used by future applications but cannot rescue an expired
    one.
  - If reports are missing when the deadline passes, the application keeps
    its original `timeout` result and no credential is issued in its name.
    A later application (new or the same release id) re-checks the current
    window and, if complete, issues the first credential for that release.
- **Revisions** — reports carry a monotonic `revision`; for each
  `(gateway, minute)` only a strictly higher revision replaces the stored one.
  Every accepted revision is also kept in a history table so a deadline
  settlement can recover the highest revision booked by that instant even if
  a newer one has since overwritten the live row. The credential records exactly
  the highest revision per gateway/minute that was booked by the deadline,
  sampled inside the same transaction that writes the credential.
- **Idempotency** — one clearance per `release_id`, first grant wins atomically
  (SQLite `BEGIN IMMEDIATE`), including concurrent applications and multiple
  processes. Retries/replays receive the original credential (`outcome:
  existing`). A refused application does not record anything, so a release
  whose earlier application timed out can still be granted by a later
  application.
- **Persistence** — clearances (credential, window, totals and revisions) live
  in SQLite and are queryable by release id after a restart. The HMAC signing
  key is also stored, so credentials issued before a restart still verify.
- **Credential** — `rc1_<HMAC-SHA256(release_id|issued_at)>`; verify with
  `POST /api/v1/credentials/verify`.

## Concurrency: waiting applications must not block report ingestion

The clearance endpoint is `async` and waits with `asyncio.sleep`, running each
short SQLite read/write via `anyio.to_thread.run_sync`. This matters because
FastAPI runs synchronous endpoints in a shared worker thread pool (40 threads
by default). With the old synchronous wait loop, 40 CI applications waiting
90s each occupied every worker: the gateways' backfill POSTs could not be
handled until the waiters timed out, so the whole batch failed even though the
missing reports arrived in time. Now waiting applications cost no worker
threads, so ingestion keeps flowing and the backfill clears the gate for
everyone.

`examples/concurrent_clearance.py` demonstrates this against a live service:

```bash
# with docker compose up (see below)
python examples/concurrent_clearance.py http://127.0.0.1:8000 --applications 40 --wait 10
```

It seeds an incomplete window, launches N applications that wait, submits the
missing report while they are still waiting, and asserts every application is
granted and the same-release replay returns the identical credential.

## Run with Docker Compose

```bash
docker compose up --build -d
# API docs:   http://localhost:8000/docs
# health:     http://localhost:8000/healthz
```

The database lives in the `clearance-data` volume, so restarts keep decisions.

Configuration (environment variables, all optional):

| Variable | Default | Meaning |
|---|---|---|
| `CLEARANCE_DB_PATH` | `data/clearance.db` | SQLite file |
| `GATEWAY_IDS` | `gateway-a,gateway-b` | exactly two unique gateway ids |
| `WINDOW_MINUTES` | `5` | complete minutes evaluated |
| `MAX_ERROR_RATIO` | `0.05` | combined 5xx limit (`0.05` or `5%`) |
| `MAX_WAIT_SECONDS` | `90` | cap for `wait_seconds` |
| `POLL_INTERVAL_SECONDS` | `0.5` | re-check interval while waiting |
| `REPORT_RETENTION_HOURS` | `24` | prune reports older than this |
| `SQLITE_BUSY_TIMEOUT_MS` | `5000` | SQLite lock timeout |

## API examples

Submit a report for each gateway for each of the last five minutes. `minute`
must be an exact UTC minute boundary in the past:

```bash
curl -X POST http://localhost:8000/api/v1/reports \
  -H 'Content-Type: application/json' \
  -d '{"gateway_id":"gateway-a","minute":"2026-12-06T15:19:00Z","revision":1,"requests":1000,"errors5xx":10}'

curl -X POST http://localhost:8000/api/v1/reports \
  -H 'Content-Type: application/json' \
  -d '{"gateway_id":"gateway-b","minute":"2026-12-06T15:19:00Z","revision":1,"requests":1000,"errors5xx":10}'
```

Apply for clearance, optionally waiting for late reports:

```bash
curl -X POST http://localhost:8000/api/v1/clearances \
  -H 'Content-Type: application/json' \
  -d '{"release_id":"rel-2026-12-06.1","wait_seconds":30}'
```

Granted (`201`, or `200` on replay):

```json
{
  "granted": true,
  "outcome": "granted",
  "release_id": "rel-2026-12-06.1",
  "credential": "rc1_...",
  "window": {"start": "2026-12-06T15:19:00Z", "end": "2026-12-06T15:23:00Z", "minutes": 5},
  "total_requests": 10000,
  "total_errors": 100,
  "error_ratio": "0.01",
  "max_error_ratio": "0.05",
  "gateways": [
    {"gateway_id": "gateway-a", "revisions": {"2026-12-06T15:19:00Z": 1, "...": 1}},
    {"gateway_id": "gateway-b", "revisions": {"2026-12-06T15:19:00Z": 1, "...": 1}}
  ],
  "missing_reports": [],
  "reason": "ok",
  "detail": "all reports complete, requests observed and 5xx ratio within limit",
  "replayed": false
}
```

Refused (`409`) with `outcome` `deferred` (zero wait), `timeout` (wait
exhausted) or `denied` (no traffic / ratio exceeded), plus `reason` and
`missing_reports`.

A `timeout` records nothing. The reports may arrive a moment later, but that
expired application is settled against deadline-time data and will not issue a
credential. CI re-applies (the same release id is allowed; the first credential
issued is the only one that release will recognise) and the now-complete
window is evaluated normally.

Look up a decision (works after restart):

```bash
curl http://localhost:8000/api/v1/clearances/rel-2026-12-06.1
```

Verify a credential:

```bash
curl -X POST http://localhost:8000/api/v1/credentials/verify \
  -H 'Content-Type: application/json' \
  -d '{"release_id":"rel-2026-12-06.1","credential":"rc1_..."}'
# {"release_id":"rel-2026-12-06.1","valid":true}
```

Full runnable walkthrough (reports, grant, replay, lookup, verify):

```bash
python examples/e2e_demo.py http://localhost:8000
```

Concurrent waiting demo (see *Concurrency* above):

```bash
python examples/concurrent_clearance.py http://localhost:8000 --applications 40 --wait 10
```

## Local development

```bash
python3 -m pip install -r requirements-dev.txt
pytest -q
uvicorn app.main:app --reload
```

## Layout

```
app/config.py    environment settings and validation
app/domain.py    minute windows, revisions, evaluation rules
app/db.py        SQLite schema, atomic report/clearance writes, signing key
app/service.py   waiting (sync + event-loop), atomic first-grant, credential signing
app/api.py       HTTP schemas and endpoints
app/main.py      app factory and /healthz
tests/           domain, service and API tests (incl. concurrency/restart/deadline)
examples/        runnable end-to-end and concurrent demos
```
