# Design

How Bulk Stage Move stays idempotent, resumable, observable, correct under concurrent edits and
fair to other traffic. Running it and the API: [README](README.md); measurements:
[BENCHMARKS.md](BENCHMARKS.md).

**Why PostgreSQL alone.** An API process, worker processes, and one database that holds the
data, queue, locks, checkpoints and progress. A broker would make every submission a dual write
(job row here, message there) that can disagree after a crash. PostgreSQL already gives atomic
commits (a chunk and its checkpoint commit together), `FOR UPDATE SKIP LOCKED` for claiming, and
constraints for the invariants.

## 1. Data model and indexing

| Table | Role |
|---|---|
| `opportunities` | Deals. PK `(workspace_id, id)`; `version` is bumped by every write |
| `stage_transitions` | Append-only history: one row per stage change, `manual` or `bulk` |
| `bulk_jobs` | The job: idempotency key and request hash, counters, cursor, lease, attempts, `last_error` |
| `bulk_job_items` | The frozen target set: PK `(job_id, seq)`, snapshot `expected_version` and `from_stage_id`, outcome |

**Tenant integrity lives in the schema:** every cross-table reference is a composite foreign key
that includes `workspace_id`. Items have no FK to opportunities, because the snapshot must outlive
the deal. **Invariants are constraints**, so a bug fails loudly instead of corrupting data:
`running` exactly when a lease token and expiry are set; `moved + skipped + failed ≤ total`, with
equality once completed; one running job per workspace (`bj_one_running_per_ws`); one bulk
transition per (job, deal) (`st_bulk_once`).

**Indexes exist only for named queries:** `(workspace_id, stage_id, id)` for stage pages (a keyset
range scan) and materialization by stage; `bj_queued (available_at, id)` for claim order; the
items PK for chunk fetches and `/items` pages. Other filters are residual predicates. Indexing
`stage_id` means opportunity updates are never HOT (0% measured).

## 2. Submission, idempotency and the snapshot

`POST /bulk-moves` is one READ COMMITTED transaction on a dedicated pool of 2 connections: insert
the job `ON CONFLICT (workspace_id, idempotency_key) DO NOTHING` (its composite FK checks the
destination), `INSERT … SELECT` the targets into `bulk_job_items` with `LIMIT 50001`, roll back
with `422` if 50,001 arrived (zero targets complete at once), `COMMIT`, then `202`.

**Durable deduplication.** The job row is the stored response; the key is unique per workspace,
and the request hash is SHA-256 of a canonical form (keys and arrays sorted, timestamps in UTC,
absent filters omitted). A concurrent duplicate waits on the unique index, then re-reads the
winner's row: an equal hash returns that job (`Idempotent-Replayed: true`), a different one gets
`422 idempotency_key_reused`. The key is decided before any check of mutable state, so a valid
replay never becomes an error because a stage changed since. Rejections and timeouts commit
nothing, so the key stays usable; a connection lost during `COMMIT` returns `503` with outcome
`unknown` rather than a guess.

**Snapshot semantics.** The target set is the committed state visible to the materializing
statement: deals created later are not added, deals edited later are skipped. A `202` therefore
means the complete target set is durable, and the job's meaning cannot drift while it runs. The
cost is a request that grows with the target count (176 ms idle at 50,000 on the benchmark
laptop), bounded by the cap.

## 3. Worker: claims and chunks

Each worker replica has one connection and one loop, polling every second.

**Claim.** One statement takes the oldest due `queued` job whose workspace has nothing running,
or a `running` job whose lease expired, `FOR UPDATE SKIP LOCKED` (concurrent claimers pass each
other), and sets `running`, a new random `lease_token` and a 30 s expiry. If two claimers pick two
jobs of one workspace, the unique index fails one: a lost race that claims nothing.

**Chunk.** One transaction (`lock_timeout` 2 s, `statement_timeout` 10 s): (a) fence and renew
the lease by token, locking the job row; (b) fetch the next 500 `pending` items after
`cursor_seq`; (c) compare-and-set the deals; (d) insert one transition per move, the count must
match; (e) record each item's outcome; (f) add counters from rows actually changed and advance the
cursor; (g) commit. Item status is the source of truth and the cursor only makes the fetch cheap:
completion requires a full no-pending check, and a wrong cursor resets and rescans. A crash costs
at most one uncommitted chunk; resuming means reading the pending items.

## 4. Concurrency and fencing

**Manual edits win.** Every opportunity write bumps `version`. The bulk CAS moves a deal only if
its version and its stage both still equal the snapshot, so a deal touched since submission is
`skipped` (`modified_since_snapshot`). The stage condition is redundant while every write bumps
the version, and is kept as a second guard.

**Both write paths wait at most 2 s** (`lock_timeout`). A manual move blocked by a chunk gets
`503 busy_retry` and writes nothing. A chunk blocked by a user waits, re-checks its `WHERE`
against the new version and skips the deal; past 2 s it rolls back and the job retries.

**Fencing.** Every job-state write (fence, progress, completion, cursor reset, retry, failure,
yield) carries `lease_token = $token AND status = 'running'` and checks its row count, so a worker
that stalled past its lease and was replaced writes nothing. `st_bulk_once` guarantees in the
database that no deal gets two bulk transitions from one job.

## 5. Recovery and retries

| Event | Behaviour |
|---|---|
| SIGTERM | Finish the chunk in flight, then yield: queued, claimable at once, attempts unchanged |
| SIGKILL / crash | The open chunk rolls back; after the 30 s lease the next claim resumes, `attempts + 1` |
| Deadlock, serialization failure | Re-run the chunk up to twice, then a job-level retry |
| Lock or statement timeout | Job-level retry at half the chunk size (floor 50) |
| Connection or unknown error | Job-level retry |
| Integrity error from one row | Savepoint per item; that item `failed` with its SQLSTATE |
| Destination stage FK violation | Fail the job |

**Job-level retries** re-queue with full-jitter backoff, `max(250 ms, uniform(0, min(300 s,
2^(n−1) s)))`; only this layer retries. `attempts` counts reclaims and job-level retries, not
yields; past 8 the job is `failed`, keeping its committed chunks with the rest `pending`. A row
failure affects one item and the job goes on: rarely reachable with this schema, but one bad row
can never block 50,000 others. The halved chunk size lives in `last_error`, so it survives a
restart until a chunk commits.

## 6. Progress and health

Counters change in the same transaction as the outcomes they count, so `GET /bulk-moves/:id`
reads one committed row: it never waits on a chunk or sees part of one.

**Health is derived on read, against the database clock, never stored.** First match wins:
`completed`/`failed` (terminal); `stalled` (running, lease expired: the next claim recovers it);
`stuck` (no progress for 5 minutes, unless queued behind a healthy job of its own workspace);
`progressing` (running, live lease, including just claimed); `retrying` (queued after a failure;
each committed chunk clears `last_error`); `waiting` (queued otherwise).

A slow job is `progressing` with a low `rate_per_sec`, a dead worker shows as `stalled` within
one lease, and no work at all as `stuck`. **Limits:** `rate_per_sec` runs from the first claim,
so it includes time queued after yields and retry backoff; and a job behind a long *global* queue
(more busy workspaces than workers) also turns `stuck` after 5 minutes, which only worker
heartbeats could tell apart from "no workers alive".

## 7. Workload isolation

Global bulk concurrency is the worker replica count (2), enforced by deployment, not the
database. Within it: **one running job per workspace**, so one tenant can't occupy every worker;
**500-row chunks**, so transactions are short and hold few locks; **pacing** at 2,000 rows/s per
job; **20 s time slices**, after which a job yields at a chunk boundary and FIFO by
`available_at` rotates workspaces; and **separate pools** (interactive 5, submission 2, 1 per
worker), so bulk work never takes an interactive connection.

**Pacing is a trade-off, not a proven necessity.** On the benchmark laptop an unpaced 50k move
finished in about 3 s instead of 26 s (about 22,000 rows/s), and at 50 req/s neither same- nor
cross-workspace interactive latency was measurably worse without pacing (BENCHMARKS.md). Pacing
bounds the WAL, CPU and lock pressure one job can add at any load; the benchmark did not reach a
load where that matters, so the default is a conservative choice, not a measured necessity.

**Known limitations:** no weights (a 50k and a 50-deal job get equal shares); fixed, not adaptive,
pacing; a global limit only as good as the replica count; no `statement_timeout` on the
interactive pool (its queries are short keyset reads and single-row writes, but nothing bounds a
pathological one); shared CPU, WAL and buffers.

## 8. Scaling

**10× (moving 500,000 deals).** Submission-time materialization fails first: 500,000 item rows
in the request transaction make a long request and a long transaction that holds back vacuum.
Going past the cap needs asynchronous, paged planning, a product change because the snapshot
moves from submission to planning time. Execution on one loop also gets long (about 4 minutes
paced), so the next steps are disjoint `seq` ranges across 2–4 workers under a per-workspace row
budget, and `bulk_job_items` partitioned by `job_id` with retention.

**A 20M-opportunity workspace.** Residual predicates scan millions of rows and B-trees outgrow
memory: composite indexes for the filters actually used, BRIN on `created_at`, hash partitioning
by `workspace_id`. A tenant that large dominates buffers, WAL and vacuum whatever the throttling,
so it belongs in its own database (the schema is workspace-scoped throughout);
`stage_transitions` needs time partitioning.

**With another week:** benchmark on production-like hardware up to saturation; cancellation (a
request flag, `cancelled` states, stop at a chunk boundary); retention for items and old jobs; a
database-enforced global worker limit; health-adaptive pacing and weighted fairness; worker
heartbeats, so health can tell a long queue from dead workers.
