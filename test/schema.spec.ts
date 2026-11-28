import { randomUUID } from 'node:crypto';
import { Client } from 'pg';
import { migrationStatus, runMigrations } from '../src/migrations/runner';
import { createScratchDb, REPO_MIGRATIONS, type ScratchDb } from './helpers';

/**
 * M1: the database itself enforces tenant integrity, the lease invariant, progress accounting,
 * item terminality and transition rules (architecture Section 3 + invariants table).
 *
 * One scratch database with the repository migrations applied. A small fixture is committed in
 * beforeAll; every test runs inside a transaction that is rolled back, and every expected
 * rejection runs inside a savepoint so the test can continue afterwards.
 */

let db: ScratchDb;
let c: Client;

/** Fixture ids: workspace A (stages a1, a2) and workspace B (stage b1), one deal and job each. */
const fx = { wsA: '', wsB: '', a1: '', a2: '', b1: '', oppA: '', oppB: '', jobA: '', jobB: '' };

type Row = Record<string, unknown>;
let keySeq = 0;

function insert(table: string, row: Row): [string, unknown[]] {
  const cols = Object.keys(row);
  const params = cols.map((_, i) => `$${i + 1}`);
  return [
    `INSERT INTO ${table} (${cols.join(', ')}) VALUES (${params.join(', ')}) RETURNING *`,
    Object.values(row),
  ];
}

const opportunity = (over: Row = {}): [string, unknown[]] =>
  insert('opportunities', {
    workspace_id: fx.wsA,
    stage_id: fx.a1,
    owner_id: 41,
    name: 'Deal',
    value_cents: 100_000,
    ...over,
  });

const job = (over: Row = {}): [string, unknown[]] =>
  insert('bulk_jobs', {
    workspace_id: fx.wsA,
    idempotency_key: `key-${++keySeq}`,
    request_hash: Buffer.alloc(32, 7),
    filters: { stage_ids: [1] },
    dest_stage_id: fx.a2,
    total_count: 10,
    ...over,
  });

const item = (over: Row = {}): [string, unknown[]] =>
  insert('bulk_job_items', {
    job_id: fx.jobA,
    seq: 1,
    opportunity_id: fx.oppA,
    expected_version: 1,
    from_stage_id: fx.a1,
    ...over,
  });

const transition = (over: Row = {}): [string, unknown[]] =>
  insert('stage_transitions', {
    workspace_id: fx.wsA,
    opportunity_id: fx.oppA,
    from_stage_id: fx.a1,
    to_stage_id: fx.a2,
    source: 'manual',
    ...over,
  });

const lease = (): Row => ({ lease_token: randomUUID(), lease_expires_at: new Date(Date.now() + 30_000) });

async function ok([sql, params]: [string, unknown[]]): Promise<Row> {
  const { rows } = await c.query<Row>(sql, params);
  return rows[0] ?? {};
}

const SQLSTATE = {
  check: '23514',
  foreignKey: '23503',
  unique: '23505',
} as const;

/**
 * Asserts PostgreSQL rejects the statement with this SQLSTATE and constraint. Where a row breaks
 * two constraints at once, PostgreSQL reports whichever it checks first, so a list is accepted.
 */
async function rejects(
  [sql, params]: [string, unknown[]],
  code: string,
  constraint: string | string[],
): Promise<void> {
  await c.query('SAVEPOINT probe');
  let error: { code?: string; constraint?: string; message?: string } | undefined;
  try {
    await c.query(sql, params);
  } catch (err) {
    error = err as typeof error;
  } finally {
    await c.query('ROLLBACK TO SAVEPOINT probe');
  }
  const expected = Array.isArray(constraint) ? constraint : [constraint];
  if (!error) {
    throw new Error(`statement succeeded; expected ${code} from ${expected.join(' or ')}`);
  }
  expect(error.code).toBe(code);
  expect(expected).toContain(error.constraint);
}

beforeAll(async () => {
  db = await createScratchDb();
  c = new Client({ connectionString: db.url });
  await c.connect();
  await runMigrations(c, REPO_MIGRATIONS);

  const id = async (sql: string, params: unknown[]): Promise<string> =>
    String((await c.query<{ id: string }>(`${sql} RETURNING id`, params)).rows[0]?.id);
  fx.wsA = await id('INSERT INTO workspaces (name) VALUES ($1)', ['Workspace A']);
  fx.wsB = await id('INSERT INTO workspaces (name) VALUES ($1)', ['Workspace B']);
  const stage = 'INSERT INTO stages (workspace_id, name, position) VALUES ($1, $2, $3)';
  fx.a1 = await id(stage, [fx.wsA, 'Qualified', 1]);
  fx.a2 = await id(stage, [fx.wsA, 'Proposal', 2]);
  fx.b1 = await id(stage, [fx.wsB, 'Qualified', 1]);
  fx.oppA = String((await ok(opportunity())).id);
  fx.oppB = String((await ok(opportunity({ workspace_id: fx.wsB, stage_id: fx.b1 }))).id);
  fx.jobA = String((await ok(job())).id);
  fx.jobB = String((await ok(job({ workspace_id: fx.wsB, dest_stage_id: fx.b1 }))).id);
});

afterAll(async () => {
  await c?.end();
  await db?.drop();
});

beforeEach(() => c.query('BEGIN'));
afterEach(() => c.query('ROLLBACK'));

describe('migration 0001_domain_schema', () => {
  it('is recorded once and leaves nothing pending', async () => {
    const { rows } = await c.query('SELECT version, name FROM schema_migrations ORDER BY version');
    expect(rows).toEqual([{ version: '0001', name: 'domain_schema' }]);
    expect((await migrationStatus(c, REPO_MIGRATIONS)).pending).toEqual([]);
  });
});

describe('valid rows across all six tables', () => {
  it('accepts a minimal consistent set of rows', async () => {
    await ok(item());
    await ok(transition());
    await ok(transition({ source: 'bulk', bulk_job_id: fx.jobA }));
    const { rows } = await c.query<{ t: string; n: number }>(`
      SELECT t, n::int AS n FROM (
      SELECT 'workspaces' AS t, count(*) AS n FROM workspaces UNION ALL
      SELECT 'stages', count(*) FROM stages UNION ALL
      SELECT 'opportunities', count(*) FROM opportunities UNION ALL
      SELECT 'bulk_jobs', count(*) FROM bulk_jobs UNION ALL
      SELECT 'bulk_job_items', count(*) FROM bulk_job_items UNION ALL
      SELECT 'stage_transitions', count(*) FROM stage_transitions) counts`);
    expect(Object.fromEntries(rows.map((r) => [r.t, r.n]))).toEqual({
      workspaces: 2,
      stages: 3,
      opportunities: 2,
      bulk_jobs: 2,
      bulk_job_items: 1,
      stage_transitions: 2,
    });
  });

  it('applies the documented defaults', async () => {
    expect(await ok(opportunity())).toMatchObject({ status: 'open', version: 1 });
    expect(await ok(job())).toMatchObject({
      status: 'queued',
      moved_count: 0,
      skipped_count: 0,
      failed_count: 0,
      cursor_seq: 0,
      attempts: 0,
      lease_token: null,
      finished_at: null,
    });
    expect(await ok(item({ seq: 2 }))).toMatchObject({ status: 'pending', reason: null, processed_at: null });
  });

  it('admits every job and item write the architecture performs (Sections 5, 6, 8)', async () => {
    // Submission: job row with total 0, items, then finalize (Section 5).
    const j = String((await ok(job({ total_count: 0 }))).id);
    await ok(item({ job_id: j, seq: 1 }));
    await ok(item({ job_id: j, seq: 2, opportunity_id: 999_999 })); // later deleted → not_found
    await c.query("UPDATE bulk_jobs SET total_count = 2, status = 'queued' WHERE id = $1", [j]);

    // Zero-target submission completes immediately.
    const zero = String((await ok(job({ total_count: 0 }))).id);
    await c.query(
      `UPDATE bulk_jobs SET total_count = 0, status = 'completed', finished_at = now() WHERE id = $1`,
      [zero],
    );

    // Claim, yield, re-claim, job-level retry, re-claim (Section 6).
    const claim = `UPDATE bulk_jobs SET status = 'running', lease_token = gen_random_uuid(),
                     lease_expires_at = now() + interval '30 seconds', lease_owner = 'w1',
                     started_at = coalesce(started_at, now()) WHERE id = $1`;
    await c.query(claim, [j]);
    await c.query(
      `UPDATE bulk_jobs SET status = 'queued', available_at = now(), lease_token = NULL,
              lease_expires_at = NULL WHERE id = $1`,
      [j],
    );
    await c.query(claim, [j]);
    await c.query(
      `UPDATE bulk_jobs SET status = 'queued', lease_token = NULL, lease_expires_at = NULL,
              attempts = attempts + 1, last_error = '{"code":"55P03"}',
              available_at = now() + interval '1 second' WHERE id = $1`,
      [j],
    );
    await c.query(claim, [j]);

    // Chunk: CAS move, transition, outcomes, counters + cursor (Section 6 steps c–f).
    await c.query(
      `UPDATE opportunities SET stage_id = $2, version = version + 1, updated_at = now()
        WHERE workspace_id = $1 AND id = $3`,
      [fx.wsA, fx.a2, fx.oppA],
    );
    await ok(transition({ source: 'bulk', bulk_job_id: j }));
    await c.query(
      `UPDATE bulk_job_items SET status = 'moved', processed_at = now() WHERE job_id = $1 AND seq = 1`,
      [j],
    );
    await c.query(
      `UPDATE bulk_job_items SET status = 'skipped', reason = 'not_found', processed_at = now()
        WHERE job_id = $1 AND seq = 2`,
      [j],
    );
    await c.query(
      `UPDATE bulk_jobs SET moved_count = moved_count + 1, skipped_count = skipped_count + 1,
              cursor_seq = 2, last_progress_at = now() WHERE id = $1`,
      [j],
    );

    // Completion clears the lease and sets finished_at.
    const done = await c.query(
      `UPDATE bulk_jobs SET status = 'completed', finished_at = now(), lease_token = NULL,
              lease_expires_at = NULL WHERE id = $1 RETURNING status`,
      [j],
    );
    expect(done.rows).toEqual([{ status: 'completed' }]);

    // Retry exhaustion: a failed job keeps its pending items and partial counters.
    const f = String((await ok(job({ total_count: 3 }))).id);
    await c.query(claim, [f]);
    await c.query(
      `UPDATE bulk_jobs SET moved_count = 1, status = 'failed', finished_at = now(),
              lease_token = NULL, lease_expires_at = NULL, last_error = '{"code":"57014"}'
        WHERE id = $1`,
      [f],
    );
  });
});

describe('tenant integrity (I1): composite foreign keys', () => {
  it('rejects an opportunity whose stage belongs to another workspace', async () => {
    await rejects(opportunity({ stage_id: fx.b1 }), SQLSTATE.foreignKey, 'opportunities_workspace_id_stage_id_fkey');
  });

  it("rejects a bulk job whose destination is another workspace's stage", async () => {
    await rejects(job({ dest_stage_id: fx.b1 }), SQLSTATE.foreignKey, 'bulk_jobs_workspace_id_dest_stage_id_fkey');
  });

  it('rejects a transition for an opportunity of another workspace', async () => {
    await rejects(
      transition({ opportunity_id: fx.oppB }),
      SQLSTATE.foreignKey,
      'stage_transitions_workspace_id_opportunity_id_fkey',
    );
  });

  it("rejects a transition whose from-stage or to-stage is another workspace's", async () => {
    await rejects(
      transition({ from_stage_id: fx.b1 }),
      SQLSTATE.foreignKey,
      'stage_transitions_workspace_id_from_stage_id_fkey',
    );
    await rejects(
      transition({ to_stage_id: fx.b1 }),
      SQLSTATE.foreignKey,
      'stage_transitions_workspace_id_to_stage_id_fkey',
    );
  });

  it('rejects a bulk transition referencing a job of another workspace', async () => {
    await rejects(
      transition({ source: 'bulk', bulk_job_id: fx.jobB }),
      SQLSTATE.foreignKey,
      'stage_transitions_workspace_id_bulk_job_id_fkey',
    );
  });

  it('accepts the same references within one workspace (control)', async () => {
    await ok(opportunity({ workspace_id: fx.wsB, stage_id: fx.b1 }));
    await ok(job({ workspace_id: fx.wsB, dest_stage_id: fx.b1 }));
  });
});

describe('workspaces, stages and opportunities: column rules', () => {
  it.each([
    ['owner_id 0', { owner_id: 0 }, 'opportunities_owner_id_check'],
    ['negative value_cents', { value_cents: -1 }, 'opportunities_value_cents_check'],
    ['unknown status', { status: 'pending' }, 'opportunities_status_check'],
    ['empty name', { name: '' }, 'opportunities_name_check'],
    ['name over 200 chars', { name: 'x'.repeat(201) }, 'opportunities_name_check'],
    ['version 0', { version: 0 }, 'opportunities_version_check'],
  ])('rejects an opportunity with %s', async (_label, over, constraint) => {
    await rejects(opportunity(over), SQLSTATE.check, constraint);
  });

  it('rejects stage position < 1 and a duplicate position within a workspace', async () => {
    const stage = (position: number, ws = fx.wsA): [string, unknown[]] =>
      insert('stages', { workspace_id: ws, name: 'S', position });
    await rejects(stage(0), SQLSTATE.check, 'stages_position_check');
    await rejects(stage(1), SQLSTATE.unique, 'stages_workspace_id_position_key');
    await ok(stage(2, fx.wsB)); // same position, other workspace
  });

  it('rejects an empty workspace name', async () => {
    await rejects(insert('workspaces', { name: '' }), SQLSTATE.check, 'workspaces_name_check');
  });
});

describe('bulk jobs: identity, idempotency and per-workspace cap', () => {
  it('rejects a second job with the same idempotency key in a workspace (I2)', async () => {
    await ok(job({ idempotency_key: 'dup' }));
    await rejects(job({ idempotency_key: 'dup' }), SQLSTATE.unique, 'bulk_jobs_workspace_id_idempotency_key_key');
  });

  it('allows the same idempotency key in different workspaces', async () => {
    await ok(job({ idempotency_key: 'shared' }));
    await ok(job({ idempotency_key: 'shared', workspace_id: fx.wsB, dest_stage_id: fx.b1 }));
  });

  it('allows at most one running job per workspace (I15)', async () => {
    await ok(job({ status: 'running', ...lease() }));
    await rejects(job({ status: 'running', ...lease() }), SQLSTATE.unique, 'bj_one_running_per_ws');
    await ok(job({ status: 'running', ...lease(), workspace_id: fx.wsB, dest_stage_id: fx.b1 }));
  });

  it('caps total_count at 50,000 and requires a 32-byte request hash', async () => {
    await ok(job({ total_count: 50_000 }));
    await rejects(job({ total_count: 50_001 }), SQLSTATE.check, 'bulk_jobs_total_count_check');
    await rejects(job({ request_hash: Buffer.alloc(31) }), SQLSTATE.check, 'bulk_jobs_request_hash_check');
  });
});

describe('lease invariant (I11): running ⇔ token and expiry', () => {
  const token = randomUUID();
  const expiry = new Date(Date.now() + 30_000);

  it('rejects a running job with no lease at all', async () => {
    await rejects(job({ status: 'running' }), SQLSTATE.check, 'bulk_jobs_running_lease_check');
  });

  // These rows break both lease CHECKs; either report proves the rejection is the lease rule.
  it('rejects a running job without a lease token', async () => {
    await rejects(job({ status: 'running', lease_expires_at: expiry }), SQLSTATE.check, [
      'bulk_jobs_running_lease_check',
      'bulk_jobs_lease_pair_check',
    ]);
  });

  it('rejects a running job without a lease expiry', async () => {
    await rejects(job({ status: 'running', lease_token: token }), SQLSTATE.check, [
      'bulk_jobs_running_lease_check',
      'bulk_jobs_lease_pair_check',
    ]);
  });

  it.each(['queued', 'completed', 'failed'])('rejects a %s job holding a lease', async (status) => {
    const terminal = status === 'queued' ? {} : { finished_at: new Date(), total_count: 0 };
    await rejects(job({ status, ...lease(), ...terminal }), SQLSTATE.check, 'bulk_jobs_running_lease_check');
  });

  it('rejects a token without an expiry, and an expiry without a token', async () => {
    await rejects(job({ lease_token: token }), SQLSTATE.check, 'bulk_jobs_lease_pair_check');
    await rejects(job({ lease_expires_at: expiry }), SQLSTATE.check, 'bulk_jobs_lease_pair_check');
  });

  it('rejects leaving running without clearing the lease (every exit must clear it)', async () => {
    const running = String((await ok(job({ status: 'running', ...lease() }))).id);
    await rejects(
      [`UPDATE bulk_jobs SET status = 'queued' WHERE id = $1`, [running]],
      SQLSTATE.check,
      'bulk_jobs_running_lease_check',
    );
  });
});

describe('progress accounting (I13, I14)', () => {
  it.each(['moved_count', 'skipped_count', 'failed_count', 'cursor_seq', 'attempts'])(
    'rejects a negative %s',
    async (column) => {
      await rejects(job({ [column]: -1 }), SQLSTATE.check, `bulk_jobs_${column}_check`);
    },
  );

  it('rejects moved + skipped + failed greater than total', async () => {
    await rejects(
      job({ total_count: 10, moved_count: 6, skipped_count: 3, failed_count: 2 }),
      SQLSTATE.check,
      'bulk_jobs_counts_within_total_check',
    );
  });

  it('rejects a completed job whose counters do not account for every item', async () => {
    await rejects(
      job({ status: 'completed', finished_at: new Date(), total_count: 10, moved_count: 9 }),
      SQLSTATE.check,
      'bulk_jobs_completed_accounted_check',
    );
  });

  it('accepts a completed job whose counters sum to the total', async () => {
    await ok(
      job({ status: 'completed', finished_at: new Date(), total_count: 10, moved_count: 7, skipped_count: 2, failed_count: 1 }),
    );
  });

  it('accepts a failed job with work still pending', async () => {
    await ok(job({ status: 'failed', finished_at: new Date(), total_count: 10, moved_count: 4 }));
  });

  it.each([
    ['completed without finished_at', { status: 'completed', total_count: 0 }],
    ['failed without finished_at', { status: 'failed' }],
    ['queued with finished_at', { status: 'queued', finished_at: new Date() }],
    ['running with finished_at', { status: 'running', finished_at: new Date(), ...lease() }],
  ])('rejects %s', async (_label, over) => {
    await rejects(job(over), SQLSTATE.check, 'bulk_jobs_finished_at_check');
  });
});

describe('bulk job items (I5)', () => {
  const now = new Date();

  it('rejects an unknown status', async () => {
    await rejects(item({ status: 'cancelled', processed_at: now }), SQLSTATE.check, 'bulk_job_items_status_check');
  });

  it('rejects a pending item with processed_at', async () => {
    await rejects(item({ processed_at: now }), SQLSTATE.check, 'bulk_job_items_processed_at_check');
  });

  it.each([
    ['moved', {}],
    ['skipped', { reason: 'not_found' }],
    ['failed', { reason: '23514' }],
  ])('rejects a %s item without processed_at', async (status, over) => {
    await rejects(item({ status, ...over }), SQLSTATE.check, 'bulk_job_items_processed_at_check');
  });

  it.each(['deleted', 'cancelled', ''])('rejects skipped with reason "%s"', async (reason) => {
    await rejects(item({ status: 'skipped', reason, processed_at: now }), SQLSTATE.check, 'bulk_job_items_reason_check');
  });

  // Regression for deviation F6: the Section 3 text accepted this row (NULL passes a CHECK).
  it('rejects skipped without a reason', async () => {
    await rejects(item({ status: 'skipped', processed_at: now }), SQLSTATE.check, 'bulk_job_items_reason_check');
  });

  it('rejects a failed item without a reason', async () => {
    await rejects(item({ status: 'failed', processed_at: now }), SQLSTATE.check, 'bulk_job_items_reason_check');
  });

  it.each([
    ['moved', { processed_at: now }],
    ['pending', {}],
  ])('rejects a %s item with a reason', async (status, over) => {
    await rejects(item({ status, reason: 'why', ...over }), SQLSTATE.check, 'bulk_job_items_reason_check');
  });

  it('accepts every valid outcome', async () => {
    await ok(item({ seq: 1 }));
    await ok(item({ seq: 2, status: 'moved', processed_at: now }));
    await ok(item({ seq: 3, status: 'skipped', reason: 'modified_since_snapshot', processed_at: now }));
    await ok(item({ seq: 4, status: 'skipped', reason: 'not_found', processed_at: now }));
    await ok(item({ seq: 5, status: 'failed', reason: '23514', processed_at: now }));
  });

  it('rejects seq < 1, a duplicate (job, seq), and an unknown job', async () => {
    await rejects(item({ seq: 0 }), SQLSTATE.check, 'bulk_job_items_seq_check');
    await ok(item({ seq: 1 }));
    await rejects(item({ seq: 1 }), SQLSTATE.unique, 'bulk_job_items_pkey');
    await rejects(item({ job_id: '987654321' }), SQLSTATE.foreignKey, 'bulk_job_items_job_id_fkey');
  });

  it('has no foreign key to opportunities: the snapshot outlives the row', async () => {
    await ok(item({ opportunity_id: '987654321' }));
  });
});

describe('stage transitions (I10)', () => {
  it('rejects identical from-stage and to-stage', async () => {
    await rejects(transition({ to_stage_id: fx.a1 }), SQLSTATE.check, 'stage_transitions_distinct_stages_check');
  });

  it('rejects a manual transition carrying a bulk job id', async () => {
    await rejects(transition({ bulk_job_id: fx.jobA }), SQLSTATE.check, 'stage_transitions_bulk_job_check');
  });

  it('rejects a bulk transition without a bulk job id', async () => {
    await rejects(transition({ source: 'bulk' }), SQLSTATE.check, 'stage_transitions_bulk_job_check');
  });

  it('rejects an unknown source', async () => {
    await rejects(transition({ source: 'import' }), SQLSTATE.check, 'stage_transitions_source_check');
  });

  it('allows one bulk transition per opportunity per job', async () => {
    await ok(transition({ source: 'bulk', bulk_job_id: fx.jobA }));
    await rejects(transition({ source: 'bulk', bulk_job_id: fx.jobA }), SQLSTATE.unique, 'st_bulk_once');
    // The architecture's dedup path: ON CONFLICT on the partial index inserts nothing.
    const [sql, params] = transition({ source: 'bulk', bulk_job_id: fx.jobA });
    const res = await c.query(
      sql.replace(
        ' RETURNING *',
        ' ON CONFLICT (bulk_job_id, opportunity_id) WHERE bulk_job_id IS NOT NULL DO NOTHING',
      ),
      params,
    );
    expect(res.rowCount).toBe(0);
  });

  it('allows many manual transitions, and bulk transitions from different jobs', async () => {
    await ok(transition());
    await ok(transition({ from_stage_id: fx.a2, to_stage_id: fx.a1 }));
    await ok(transition());
    const otherJob = String((await ok(job())).id);
    await ok(transition({ source: 'bulk', bulk_job_id: fx.jobA }));
    await ok(transition({ source: 'bulk', bulk_job_id: otherJob }));
  });
});

describe('catalog: the schema PostgreSQL actually holds', () => {
  async function rows(sql: string): Promise<Row[]> {
    return (await c.query<Row>(sql)).rows;
  }

  it('has exactly the six domain tables plus schema_migrations', async () => {
    expect(await rows("SELECT tablename FROM pg_tables WHERE schemaname = 'public' ORDER BY 1")).toEqual(
      ['bulk_job_items', 'bulk_jobs', 'opportunities', 'schema_migrations', 'stage_transitions', 'stages', 'workspaces'].map(
        (tablename) => ({ tablename }),
      ),
    );
  });

  it('has exactly the indexes of Section 11 (two on opportunities)', async () => {
    const indexes = await rows(
      `SELECT tablename, indexname, indexdef FROM pg_indexes
        WHERE schemaname = 'public' AND tablename <> 'schema_migrations' ORDER BY 1, 2`,
    );
    expect(indexes.map((i) => `${String(i.tablename)}: ${String(i.indexdef).replace(/ ON public\.\w+ USING btree/, '')}`)).toEqual([
      'bulk_job_items: CREATE UNIQUE INDEX bulk_job_items_pkey (job_id, seq)',
      "bulk_jobs: CREATE UNIQUE INDEX bj_one_running_per_ws (workspace_id) WHERE (status = 'running'::text)",
      "bulk_jobs: CREATE INDEX bj_queued (available_at, id) WHERE (status = 'queued'::text)",
      'bulk_jobs: CREATE UNIQUE INDEX bulk_jobs_pkey (id)',
      'bulk_jobs: CREATE UNIQUE INDEX bulk_jobs_workspace_id_id_key (workspace_id, id)',
      'bulk_jobs: CREATE UNIQUE INDEX bulk_jobs_workspace_id_idempotency_key_key (workspace_id, idempotency_key)',
      'opportunities: CREATE INDEX opp_ws_stage_id (workspace_id, stage_id, id)',
      'opportunities: CREATE UNIQUE INDEX opportunities_pkey (workspace_id, id)',
      'stage_transitions: CREATE UNIQUE INDEX st_bulk_once (bulk_job_id, opportunity_id) WHERE (bulk_job_id IS NOT NULL)',
      'stage_transitions: CREATE UNIQUE INDEX stage_transitions_pkey (id)',
      'stages: CREATE UNIQUE INDEX stages_pkey (id)',
      'stages: CREATE UNIQUE INDEX stages_workspace_id_id_key (workspace_id, id)',
      'stages: CREATE UNIQUE INDEX stages_workspace_id_position_key (workspace_id, "position")',
      'workspaces: CREATE UNIQUE INDEX workspaces_pkey (id)',
    ]);
  });

  it('has exactly the foreign keys of Section 3, none from items to opportunities', async () => {
    const fks = await rows(
      `SELECT conrelid::regclass::text AS tbl, pg_get_constraintdef(oid) AS def
         FROM pg_constraint WHERE contype = 'f' AND connamespace = 'public'::regnamespace
        ORDER BY 1, 2`,
    );
    expect(fks.map((f) => `${String(f.tbl)}: ${String(f.def)}`)).toEqual([
      'bulk_job_items: FOREIGN KEY (job_id) REFERENCES bulk_jobs(id)',
      'bulk_jobs: FOREIGN KEY (workspace_id) REFERENCES workspaces(id)',
      'bulk_jobs: FOREIGN KEY (workspace_id, dest_stage_id) REFERENCES stages(workspace_id, id)',
      'opportunities: FOREIGN KEY (workspace_id) REFERENCES workspaces(id)',
      'opportunities: FOREIGN KEY (workspace_id, stage_id) REFERENCES stages(workspace_id, id)',
      'stage_transitions: FOREIGN KEY (workspace_id, bulk_job_id) REFERENCES bulk_jobs(workspace_id, id)',
      'stage_transitions: FOREIGN KEY (workspace_id, from_stage_id) REFERENCES stages(workspace_id, id)',
      'stage_transitions: FOREIGN KEY (workspace_id, opportunity_id) REFERENCES opportunities(workspace_id, id)',
      'stage_transitions: FOREIGN KEY (workspace_id, to_stage_id) REFERENCES stages(workspace_id, id)',
      'stages: FOREIGN KEY (workspace_id) REFERENCES workspaces(id)',
    ]);
  });

  it('keeps bulk_job_items free of workspace_id: the job is the tenant boundary', async () => {
    const cols = await rows(
      `SELECT column_name FROM information_schema.columns
        WHERE table_schema = 'public' AND table_name = 'bulk_job_items' ORDER BY ordinal_position`,
    );
    expect(cols.map((r) => r.column_name)).toEqual([
      'job_id', 'seq', 'opportunity_id', 'expected_version', 'from_stage_id', 'status', 'reason', 'processed_at',
    ]);
  });

  it('has every CHECK constraint the invariants rely on', async () => {
    const checks = await rows(
      `SELECT conname FROM pg_constraint
        WHERE contype = 'c' AND connamespace = 'public'::regnamespace ORDER BY 1`,
    );
    expect(checks.map((r) => r.conname)).toEqual([
      'bulk_job_items_processed_at_check',
      'bulk_job_items_reason_check',
      'bulk_job_items_seq_check',
      'bulk_job_items_status_check',
      'bulk_jobs_attempts_check',
      'bulk_jobs_completed_accounted_check',
      'bulk_jobs_counts_within_total_check',
      'bulk_jobs_cursor_seq_check',
      'bulk_jobs_failed_count_check',
      'bulk_jobs_finished_at_check',
      'bulk_jobs_idempotency_key_check',
      'bulk_jobs_lease_pair_check',
      'bulk_jobs_moved_count_check',
      'bulk_jobs_request_hash_check',
      'bulk_jobs_running_lease_check',
      'bulk_jobs_skipped_count_check',
      'bulk_jobs_status_check',
      'bulk_jobs_total_count_check',
      'opportunities_name_check',
      'opportunities_owner_id_check',
      'opportunities_status_check',
      'opportunities_value_cents_check',
      'opportunities_version_check',
      'stage_transitions_bulk_job_check',
      'stage_transitions_distinct_stages_check',
      'stage_transitions_source_check',
      'stages_name_check',
      'stages_position_check',
      'workspaces_name_check',
    ]);
  });
});
