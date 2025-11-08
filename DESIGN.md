
# queuectl — Design Notes

## Data Model
- `jobs`: core job state machine (pending → processing → completed/failed → dead)
- `dlq`: copy of permanently failed jobs (payload is the JSON representation)
- `config`: simple key/value overrides

## Concurrency
- SQLite WAL mode
- Atomic claim via a short `BEGIN IMMEDIATE` transaction, then `UPDATE ... WHERE state='pending'`

## Retries & Backoff
- Exponential: `delay = backoff_base ** attempts`
- Stored as `run_at` to make the job ineligible until due

## Graceful Shutdown
- Workers check a shared shutdown flag file and exit between jobs

## Extensibility
- Add `priority` column + index to support priority queues
- Add `job_logs` table to persist stdout/stderr, durations, return codes
- Expose a tiny HTTP status page with counts and last N jobs

## Logging & Priority
- job_logs table stores stdout/stderr/returncode
- priority column in jobs controls execution order
