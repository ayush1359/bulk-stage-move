-- Domain schema: architecture baseline, Section 3 (data model) and the invariants table.
--
-- Tenant integrity (I1) lives in composite foreign keys onto (workspace_id, id) targets.
-- Idempotency (I2), one running job per workspace (I15), the lease invariant (I11),
-- item terminality (I5), progress accounting (I13, I14) and one bulk transition per
-- opportunity per job (I10) are constraints, so an application bug fails loudly instead
-- of corrupting data. Indexes exist only for named queries (D12, Section 11).
--
-- Column-level CHECKs keep PostgreSQL's generated names (<table>_<column>_check);
-- multi-column CHECKs are named explicitly so violations are identifiable.

CREATE TABLE workspaces (
  id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  name        text NOT NULL CHECK (length(name) BETWEEN 1 AND 200),
  created_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE stages (
  id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  workspace_id  bigint NOT NULL REFERENCES workspaces(id),
  name          text   NOT NULL CHECK (length(name) BETWEEN 1 AND 100),
  position      int    NOT NULL CHECK (position >= 1),
  UNIQUE (workspace_id, position),
  UNIQUE (workspace_id, id)                       -- target of composite FKs
);

CREATE TABLE opportunities (
  id            bigint GENERATED ALWAYS AS IDENTITY,  -- globally unique by sequence
  workspace_id  bigint NOT NULL REFERENCES workspaces(id),
  stage_id      bigint NOT NULL,
  owner_id      bigint NOT NULL CHECK (owner_id > 0), -- users out of scope: no FK
  name          text   NOT NULL CHECK (length(name) BETWEEN 1 AND 200),
  value_cents   bigint NOT NULL CHECK (value_cents >= 0),
  status        text   NOT NULL DEFAULT 'open'
    CHECK (status IN ('open','won','lost','abandoned')),
  version       int    NOT NULL DEFAULT 1 CHECK (version >= 1), -- bumped by every write
  created_at    timestamptz NOT NULL DEFAULT now(),
  updated_at    timestamptz NOT NULL DEFAULT now(),  -- informational only
  PRIMARY KEY (workspace_id, id),                   -- tenant-scoped lookups + FK target
  FOREIGN KEY (workspace_id, stage_id) REFERENCES stages (workspace_id, id)
);
CREATE INDEX opp_ws_stage_id ON opportunities (workspace_id, stage_id, id);

CREATE TABLE bulk_jobs (
  id                bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  workspace_id      bigint NOT NULL REFERENCES workspaces(id),
  idempotency_key   text   NOT NULL CHECK (length(idempotency_key) BETWEEN 1 AND 255),
  request_hash      bytea  NOT NULL CHECK (octet_length(request_hash) = 32), -- SHA-256
  filters           jsonb  NOT NULL,                 -- audit/display; execution uses items
  dest_stage_id     bigint NOT NULL,
  status            text   NOT NULL DEFAULT 'queued'
    CHECK (status IN ('queued','running','completed','failed')),
  total_count       int    NOT NULL CHECK (total_count BETWEEN 0 AND 50000),
  moved_count       int    NOT NULL DEFAULT 0 CHECK (moved_count >= 0),
  skipped_count     int    NOT NULL DEFAULT 0 CHECK (skipped_count >= 0),
  failed_count      int    NOT NULL DEFAULT 0 CHECK (failed_count >= 0),
  cursor_seq        int    NOT NULL DEFAULT 0 CHECK (cursor_seq >= 0),
  available_at      timestamptz NOT NULL DEFAULT now(),
  lease_token       uuid,
  lease_expires_at  timestamptz,
  lease_owner       text,                            -- worker id, debugging only
  attempts          int    NOT NULL DEFAULT 0 CHECK (attempts >= 0),
  last_error        jsonb,
  created_at        timestamptz NOT NULL DEFAULT now(),
  started_at        timestamptz,
  last_progress_at  timestamptz,
  finished_at       timestamptz,
  UNIQUE (workspace_id, idempotency_key),           -- I2
  UNIQUE (workspace_id, id),                        -- GET by id + transitions FK target
  FOREIGN KEY (workspace_id, dest_stage_id) REFERENCES stages (workspace_id, id),
  -- lease invariant: running <=> token AND expiry; otherwise both NULL
  CONSTRAINT bulk_jobs_running_lease_check
    CHECK ((status = 'running') = (lease_token IS NOT NULL AND lease_expires_at IS NOT NULL)),
  CONSTRAINT bulk_jobs_lease_pair_check
    CHECK ((lease_token IS NULL) = (lease_expires_at IS NULL)),
  -- progress accounting (I13, I14)
  CONSTRAINT bulk_jobs_counts_within_total_check
    CHECK (moved_count + skipped_count + failed_count <= total_count),
  CONSTRAINT bulk_jobs_completed_accounted_check
    CHECK (status <> 'completed' OR moved_count + skipped_count + failed_count = total_count),
  CONSTRAINT bulk_jobs_finished_at_check
    CHECK ((status IN ('completed','failed')) = (finished_at IS NOT NULL))
);
CREATE UNIQUE INDEX bj_one_running_per_ws ON bulk_jobs (workspace_id) WHERE status = 'running';
CREATE INDEX bj_queued ON bulk_jobs (available_at, id) WHERE status = 'queued';

CREATE TABLE bulk_job_items (
  job_id            bigint NOT NULL REFERENCES bulk_jobs(id),
  seq               int    NOT NULL CHECK (seq >= 1),  -- dense 1..total: chunk order
  opportunity_id    bigint NOT NULL,                   -- no FK: the snapshot outlives the row
  expected_version  int    NOT NULL,
  from_stage_id     bigint NOT NULL,
  status            text   NOT NULL DEFAULT 'pending'
    CHECK (status IN ('pending','moved','skipped','failed')),
  reason            text,
  processed_at      timestamptz,
  PRIMARY KEY (job_id, seq),
  CONSTRAINT bulk_job_items_processed_at_check
    CHECK ((status = 'pending') = (processed_at IS NULL)),
  -- Deviation F6 from Section 3: `reason IS NOT NULL AND` added to the skipped branch. Without
  -- it, a NULL reason makes the branch NULL, and a NULL CHECK result passes.
  CONSTRAINT bulk_job_items_reason_check
    CHECK (CASE status
             WHEN 'skipped' THEN reason IS NOT NULL
                             AND reason IN ('modified_since_snapshot','not_found')
             WHEN 'failed'  THEN reason IS NOT NULL
             ELSE reason IS NULL END)
);

CREATE TABLE stage_transitions (
  id              bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  workspace_id    bigint NOT NULL,
  opportunity_id  bigint NOT NULL,
  from_stage_id   bigint NOT NULL,
  to_stage_id     bigint NOT NULL,
  source          text   NOT NULL CHECK (source IN ('manual','bulk')),
  bulk_job_id     bigint,
  created_at      timestamptz NOT NULL DEFAULT now(),
  FOREIGN KEY (workspace_id, opportunity_id) REFERENCES opportunities (workspace_id, id),
  FOREIGN KEY (workspace_id, from_stage_id)  REFERENCES stages (workspace_id, id),
  FOREIGN KEY (workspace_id, to_stage_id)    REFERENCES stages (workspace_id, id),
  -- MATCH SIMPLE: not checked when bulk_job_id IS NULL, which is right for manual moves
  FOREIGN KEY (workspace_id, bulk_job_id)    REFERENCES bulk_jobs (workspace_id, id),
  CONSTRAINT stage_transitions_distinct_stages_check
    CHECK (from_stage_id <> to_stage_id),
  CONSTRAINT stage_transitions_bulk_job_check
    CHECK ((source = 'bulk') = (bulk_job_id IS NOT NULL))
);
CREATE UNIQUE INDEX st_bulk_once ON stage_transitions (bulk_job_id, opportunity_id)
  WHERE bulk_job_id IS NOT NULL;                    -- I10
