
# queuectl — CLI Job Queue (SQLite, Workers, Retries, DLQ)

A minimal background job queue with multiple workers, exponential backoff retries, a Dead Letter Queue (DLQ),
SQLite persistence, graceful shutdown, and configuration via CLI.

---

## 1) Setup Instructions

```bash
# Clone your repo and cd into it:
cd queuectl

# (Optional) Use a virtualenv
python -m venv .venv && source .venv/bin/activate

# No dependencies needed (stdlib only). Make the wrapper executable:
chmod +x queuectl.sh
```

You can also run without the wrapper:
```bash
PYTHONPATH=. python -m queuectl status
```

Set a custom DB path with `QUEUECTL_DB=/absolute/path/to/queue.db`.

---

## 2) Usage Examples

Start workers:
```bash
./queuectl.sh worker start --count 3
# -> worker started pid=12345
# -> worker started pid=12346
# -> worker started pid=12347
```

Enqueue jobs:
```bash
./queuectl.sh enqueue '{"id":"job1","command":"echo Hello"}'
./queuectl.sh enqueue '{"id":"job2","command":"sleep 2 && echo Done"}'
./queuectl.sh enqueue '{"id":"bad","command":"does-not-exist"}'
# -> enqueued job1
# -> enqueued job2
# -> enqueued bad
```

Inspect status and lists:
```bash
./queuectl.sh status
# Jobs: {'pending': 0, 'processing': 0, 'completed': 2, 'failed': 1, 'dead': 0, 'dlq': 0}
# Active workers: 3 [12345, 12346, 12347]

./queuectl.sh list --state completed
# {"id":"job1",...}
# {"id":"job2",...}

./queuectl.sh list --state failed
# {"id":"bad",...,"attempts":1,"state":"failed","last_error":"exit=127 ..."}
```

DLQ and retries:
```bash
./queuectl.sh dlq list
# (empty until retries exceed max_retries)

# Change config (hyphenated aliases supported):
./queuectl.sh config set max-retries 1
./queuectl.sh config set backoff-base 2
./queuectl.sh config set job-timeout-sec 10

# After enough retries:
./queuectl.sh dlq list
# {"id":"bad","payload":"{...}","failed_at":"..."}

# Retry from DLQ:
./queuectl.sh dlq retry bad
# -> retried bad from dlq
```

Graceful stop:
```bash
./queuectl.sh worker stop
# Requested graceful shutdown. Workers will exit after finishing current job.
```

---

## 3) Architecture Overview

- **Storage**: SQLite (tables: `jobs`, `dlq`, `config`) in WAL mode for safe concurrency.
- **Claiming**: Workers run an atomic short `BEGIN IMMEDIATE` txn to pick the oldest eligible `pending` job and flip it to `processing` → prevents duplicates.
- **Execution**: `subprocess.run(..., shell=True)`; exit code `0` = success.
- **Retries**: On failure/timeout, increment `attempts`. If `attempts <= max_retries`, schedule retry with `run_at = now + (backoff_base ** attempts)` seconds.
- **DLQ**: After exceeding `max_retries`, job is copied into `dlq` and removed from `jobs`. `dlq retry <id>` re-enqueues.
- **Graceful Shutdown**: A shutdown flag is created by `worker stop`; each worker checks between jobs and exits cleanly.
- **Configuration**: `max_retries`, `backoff_base`, `job_timeout_sec` (0 disables timeout). CLI accepts both underscore and hyphen key names.

---

## 4) Assumptions & Trade-offs

- Single-node demo using SQLite; for multi-host, prefer Postgres/Redis and an external process supervisor.
- FIFO by `created_at` (priority can be added).
- Output logging (stdout/stderr) not persisted; can be extended.
- No web dashboard (out of scope), but stats endpoints are easy to add.

---

## 5) Testing Instructions

A minimal smoke test is provided:

```bash
bash tests/smoke.sh
```

It verifies:
1. A successful job completes.
2. A failing job retries with backoff and eventually reaches DLQ after low `max_retries`.
3. Multiple workers run concurrently without duplicate execution.
4. Invalid commands fail gracefully.
5. State persists (SQLite file) across restarts.

### New Features Added
- Job priority queues (higher priority runs first)
- Job output logging stored in job_logs table
- Logs captured automatically for each run
